import type { FastifyInstance } from 'fastify';
import { readFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { getDatabase } from '@platform/database';
import { sql } from 'kysely';
import { z } from 'zod';
import { AppError } from './errors.js';

const SendMessageSchema = z.object({
  accountId: z.string().uuid(),
  text: z.string().trim().min(1).max(10_000),
});

const CursorSchema = z.object({
  id: z.string().uuid(),
  sentAt: z.string().datetime(),
  asOfSeq: z.string().regex(/^\d{1,19}$/),
});

const supportedMediaMimeTypes = new Set([
  'image/jpeg',
  'image/png',
  'image/gif',
  'image/webp',
  'audio/mpeg',
  'audio/ogg',
  'video/mp4',
  'application/pdf',
]);

export function registerMessages(app: FastifyInstance): void {
  const db = getDatabase();
  const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../../');
  const mediaDirectory = process.env.MEDIA_DIR
    ? resolve(projectRoot, process.env.MEDIA_DIR)
    : join(projectRoot, 'media');

  app.post<{ Params: { id: string } }>(
    '/api/groups/:id/send',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const body = SendMessageSchema.parse(request.body);
      const clientMsgId = crypto.randomUUID();
      const message = await db.transaction().execute(async (trx) => {
        const group = await trx
          .selectFrom('groups')
          .select(['id', 'status'])
          .where('id', '=', groupId)
          .forUpdate()
          .executeTakeFirst();
        if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
        if (group.status !== 'active') {
          throw new AppError('ACCOUNT_UNAVAILABLE', 'Group is not available for sending.', 409);
        }

        const account = await trx
          .selectFrom('accounts')
          .select(['id', 'status', 'platform_user_id'])
          .where('id', '=', body.accountId)
          .forUpdate()
          .executeTakeFirst();
        if (!account) throw new AppError('ACCOUNT_NOT_FOUND', 'Account was not found.', 404);
        if (account.status !== 'online' && account.status !== 'rate_limited') {
          throw new AppError('ACCOUNT_UNAVAILABLE', 'Account is not available for sending.', 409);
        }

        const membership = await trx
          .selectFrom('group_members')
          .select('id')
          .where('group_id', '=', group.id)
          .where('account_id', '=', account.id)
          .where('left_at', 'is', null)
          .executeTakeFirst();
        if (!membership) {
          throw new AppError('ACCOUNT_NOT_IN_GROUP', 'Account is not a current group member.', 409);
        }

        const now = new Date();
        return trx
          .insertInto('messages')
          .values({
            group_id: group.id,
            client_msg_id: clientMsgId,
            sender_account_id: account.id,
            sender_platform_user_id: account.platform_user_id,
            text: body.text,
            sent_at: now,
            received_at: now,
            is_own: true,
            delivery_status: 'queued',
          })
          .returning('client_msg_id')
          .executeTakeFirstOrThrow();
      });
      return reply.code(202).send({ clientMsgId: message.client_msg_id });
    },
  );

  app.get<{ Params: { id: string }; Querystring: { before?: string; limit?: string } }>(
    '/api/groups/:id/messages',
    { preHandler: app.authenticate },
    async (request) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const query = z
        .object({
          before: z.string().optional(),
          limit: z.coerce.number().int().min(1).max(100).default(50),
        })
        .parse(request.query);
      const group = await db
        .selectFrom('groups')
        .select('id')
        .where('id', '=', groupId)
        .executeTakeFirst();
      if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);

      const cursor = query.before ? decodeCursor(query.before) : null;
      const asOfSeq =
        cursor?.asOfSeq ??
        String(
          (
            await sql<{ value: string | number }>`
              select value from ws_event_counter where id = 1
            `.execute(db)
          ).rows[0]?.value ?? 0,
        );
      const rows = await sql<{
        local_message_id: string;
        sent_at: Date;
        snapshot: Record<string, unknown>;
      }>`
        with snapshot as (
          select distinct on (version.message_id)
            version.local_message_id, version.sent_at, version.snapshot
          from message_versions as version
          join messages as message on message.id = version.message_id
          where message.group_id = ${groupId}
            and version.valid_from_seq <= ${asOfSeq}::bigint
          order by version.message_id, version.valid_from_seq desc
        )
        select local_message_id, sent_at, snapshot
        from snapshot
        where (
          ${cursor?.sentAt ?? null}::timestamptz is null
          or (sent_at, local_message_id) < (
            ${cursor?.sentAt ?? null}::timestamptz,
            ${cursor?.id ?? null}::uuid
          )
        )
        order by sent_at desc, local_message_id desc
        limit ${query.limit + 1}
      `
        .execute(db)
        .then((result) => result.rows);
      const hasMore = rows.length > query.limit;
      const page = rows.slice(0, query.limit);
      const last = page.at(-1);
      return {
        items: page.map(({ snapshot, sent_at, local_message_id }) => ({
          msgId: stringValue(snapshot.gateway_msg_id),
          clientMsgId: stringValue(snapshot.client_msg_id),
          senderPlatformUserId: stringValue(snapshot.sender_platform_user_id),
          isOwn: snapshot.is_own === true,
          text: String(snapshot.text ?? ''),
          sentAt: sent_at.toISOString(),
          deliveryStatus: String(snapshot.delivery_status ?? 'sent'),
          failCode: stringValue(snapshot.error_code),
          mediaDownloadStatus: String(snapshot.media_download_status ?? 'none'),
          mediaUrl:
            typeof snapshot.local_file_path === 'string'
              ? `/api/groups/${groupId}/messages/${local_message_id}/media`
              : null,
        })),
        nextCursor:
          hasMore && last ? encodeCursor(last.local_message_id, last.sent_at, asOfSeq) : null,
      };
    },
  );

  app.get<{ Params: { id: string; messageId: string } }>(
    '/api/groups/:id/messages/:messageId/media',
    { preHandler: app.authenticate },
    async (request, reply) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const messageId = z.string().uuid().parse(request.params.messageId);
      const media = await sql<{ local_file_path: string | null; media_mime_type: string | null }>`
        select local_file_path, media_mime_type
        from messages
        where id = ${messageId} and group_id = ${groupId}
      `.execute(db);
      const row = media.rows[0];
      if (!row?.local_file_path) throw new AppError('NOT_FOUND', 'Media was not found.', 404);
      const filename = safeMediaFilename(row.local_file_path);
      if (!filename) throw new AppError('NOT_FOUND', 'Media was not found.', 404);
      try {
        const bytes = await readFile(join(mediaDirectory, filename));
        return reply
          .type(safeMediaMimeType(row.media_mime_type))
          .header(
            'content-disposition',
            `attachment; filename="group-message-media${filename.slice(filename.lastIndexOf('.'))}"`,
          )
          .header('cache-control', 'private, max-age=3600')
          .header('x-content-type-options', 'nosniff')
          .send(bytes);
      } catch {
        throw new AppError('NOT_FOUND', 'Media was not found.', 404);
      }
    },
  );
}

function safeMediaFilename(relativePath: string): string | null {
  if (!relativePath.startsWith('media/')) return null;
  const filename = relativePath.slice('media/'.length);
  if (!/^[0-9a-f-]{36}\.(?:jpg|png|gif|webp|mp3|ogg|mp4|pdf|bin)$/.test(filename)) {
    return null;
  }
  return filename;
}

function safeMediaMimeType(value: string | null): string {
  return value && supportedMediaMimeTypes.has(value) ? value : 'application/octet-stream';
}

function encodeCursor(id: string, sentAt: Date, asOfSeq: string): string {
  return Buffer.from(JSON.stringify({ id, sentAt: sentAt.toISOString(), asOfSeq })).toString(
    'base64url',
  );
}

function decodeCursor(value: string): z.infer<typeof CursorSchema> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(value, 'base64url').toString('utf8')) as unknown;
  } catch {
    throw new AppError('VALIDATION_ERROR', 'Message cursor is invalid.', 400);
  }
  const result = CursorSchema.safeParse(parsed);
  if (!result.success) throw new AppError('VALIDATION_ERROR', 'Message cursor is invalid.', 400);
  return result.data;
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}
