import type { FastifyInstance } from 'fastify';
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

export function registerMessages(app: FastifyInstance): void {
  const db = getDatabase();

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
        items: page.map(({ snapshot, sent_at }) => ({
          msgId: stringValue(snapshot.gateway_msg_id),
          clientMsgId: stringValue(snapshot.client_msg_id),
          senderPlatformUserId: stringValue(snapshot.sender_platform_user_id),
          isOwn: snapshot.is_own === true,
          text: String(snapshot.text ?? ''),
          sentAt: sent_at.toISOString(),
          deliveryStatus: String(snapshot.delivery_status ?? 'sent'),
          failCode: stringValue(snapshot.error_code),
        })),
        nextCursor:
          hasMore && last ? encodeCursor(last.local_message_id, last.sent_at, asOfSeq) : null,
      };
    },
  );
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
