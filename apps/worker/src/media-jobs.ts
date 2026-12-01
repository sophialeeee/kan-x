import { randomUUID } from 'node:crypto';
import { mkdir, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname, extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { getDatabase } from '@platform/database';
import { sql } from 'kysely';

const db = getDatabase();
const gatewayUrl = process.env.GATEWAY_URL ?? 'http://localhost:4001';
const maxMediaBytes = 20 * 1024 * 1024;
const maxDownloadAttempts = 5;
const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../../');
const mediaDirectory = process.env.MEDIA_DIR
  ? resolve(projectRoot, process.env.MEDIA_DIR)
  : join(projectRoot, 'media');

type MediaDownload = {
  id: string;
  media_url: string;
  media_download_attempts: number;
  media_download_lease_owner: string | null;
};

export async function processOneMediaDownload(workerId: string): Promise<void> {
  const claimed = await db.transaction().execute(async (trx) => {
    const now = new Date();
    const row = await sql<MediaDownload>`
      with candidate as (
        select id from messages
        where media_url is not null
          and media_download_attempts < ${maxDownloadAttempts}
          and media_download_after <= ${now}
          and (
            media_download_status = 'pending'
            or (media_download_status = 'downloading' and media_download_lease_until <= ${now})
          )
        order by media_download_after, received_at, id
        for update skip locked
        limit 1
      )
      update messages as message
      set media_download_status = 'downloading',
          media_download_attempts = message.media_download_attempts + 1,
          media_download_lease_owner = ${workerId},
          media_download_lease_until = ${new Date(now.getTime() + 30_000)},
          media_download_error = null,
          updated_at = ${now}
      from candidate
      where message.id = candidate.id
      returning message.id, message.media_url, message.media_download_attempts,
        message.media_download_lease_owner
    `.execute(trx);
    return row.rows[0] ?? null;
  });
  if (!claimed) return;

  let temporaryPath: string | null = null;
  let targetPath: string | null = null;
  let relativePath: string | null = null;
  try {
    const downloaded = await downloadMedia(claimed.media_url);
    await mkdir(mediaDirectory, { recursive: true, mode: 0o700 });
    const extension = extensionForMimeType(downloaded.mimeType);
    const filename = `${claimed.id}.${extension}`;
    relativePath = `media/${filename}`;
    targetPath = join(mediaDirectory, filename);
    temporaryPath = `${targetPath}.part-${randomUUID()}`;
    await writeFile(temporaryPath, downloaded.bytes, { mode: 0o600, flag: 'wx' });
    await rename(temporaryPath, targetPath);

    const saved = await db.transaction().execute(async (trx) => {
      const row = await sql`
        update messages
        set local_file_path = ${relativePath},
            media_mime_type = ${downloaded.mimeType},
            media_download_status = 'complete',
            media_download_error = null,
            media_download_lease_owner = null,
            media_download_lease_until = null,
            updated_at = now()
        where id = ${claimed.id}
          and media_download_status = 'downloading'
          and media_download_lease_owner = ${workerId}
        returning id
      `.execute(trx);
      if (!row.rows[0]) return false;

      await sql`
        insert into agent_media_references(agent_run_id, message_id)
        select run.id, ${claimed.id}::uuid
        from agent_runs as run
        where run.status = 'running'
          and ${claimed.id}::uuid = any(run.trigger_message_ids)
        on conflict do nothing
      `.execute(trx);
      return true;
    });
    if (!saved && targetPath) {
      await unlink(targetPath).catch(() => undefined);
    }
  } catch (error) {
    if (temporaryPath) await unlink(temporaryPath).catch(() => undefined);
    if (targetPath && relativePath) {
      try {
        const persisted = await db
          .selectFrom('messages')
          .select('local_file_path')
          .where('id', '=', claimed.id)
          .executeTakeFirst();
        if (persisted?.local_file_path !== relativePath) {
          await unlink(targetPath).catch(() => undefined);
        }
      } catch {
        // If database state is uncertain, keep the file rather than break a committed reference.
      }
    }
    await recordDownloadFailure(claimed, workerId, error);
  }
}

export async function expireOldMedia(): Promise<void> {
  const retentionDays = parsePositiveInteger(process.env.MEDIA_RETENTION_DAYS, 30, 3650);
  await db.transaction().execute(async (trx) => {
    const expired = await sql<{ id: string; local_file_path: string }>`
      select message.id, message.local_file_path
      from messages as message
      where message.local_file_path is not null
        and message.received_at < now() - (${retentionDays}::text || ' days')::interval
        and not exists (
          select 1 from agent_media_references as reference
          join agent_runs as run on run.id = reference.agent_run_id
          where reference.message_id = message.id and run.status = 'running'
        )
        and not exists (
          select 1 from agent_runs as run
          where run.status = 'running' and message.id = any(run.trigger_message_ids)
        )
      order by message.received_at
      for update of message skip locked
      limit 25
    `.execute(trx);

    for (const item of expired.rows) {
      await trx
        .insertInto('media_cleanup_jobs')
        .values({ local_file_path: item.local_file_path })
        .onConflict((conflict) => conflict.column('local_file_path').doNothing())
        .execute();
      await trx
        .updateTable('messages')
        .set({
          local_file_path: null,
          media_mime_type: null,
          media_url: null,
          media_download_status: 'none',
          media_download_error: 'MEDIA_EXPIRED',
          updated_at: new Date(),
        })
        .where('id', '=', item.id)
        .execute();
      await sql`
        update message_versions
        set snapshot = jsonb_set(
          snapshot - 'local_file_path' - 'media_mime_type',
          '{media_download_status}',
          '"none"'::jsonb,
          true
        )
        where message_id = ${item.id}
      `.execute(trx);
    }
  });
  await processOneMediaCleanup();
}

export async function processOneMediaCleanup(): Promise<void> {
  const cleanup = await db.transaction().execute(async (trx) => {
    const row = await trx
      .selectFrom('media_cleanup_jobs')
      .select(['local_file_path', 'attempts'])
      .where('run_after', '<=', new Date())
      .orderBy('run_after')
      .forUpdate()
      .skipLocked()
      .executeTakeFirst();
    return row ?? null;
  });
  if (!cleanup) return;

  try {
    const filePath = resolveMediaPath(cleanup.local_file_path);
    await unlink(filePath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error;
    });
    await db
      .deleteFrom('media_cleanup_jobs')
      .where('local_file_path', '=', cleanup.local_file_path)
      .execute();
  } catch {
    await db
      .updateTable('media_cleanup_jobs')
      .set({
        attempts: cleanup.attempts + 1,
        run_after: new Date(Date.now() + Math.min(60_000, 1000 * 2 ** cleanup.attempts)),
      })
      .where('local_file_path', '=', cleanup.local_file_path)
      .execute();
  }
}

async function recordDownloadFailure(
  claimed: MediaDownload,
  workerId: string,
  error: unknown,
): Promise<void> {
  const message = error instanceof Error ? error.message.slice(0, 300) : 'Media download failed';
  const permanent = message.startsWith('HTTP 404') || message.startsWith('Rejected media URL');
  const exhausted = claimed.media_download_attempts >= maxDownloadAttempts || permanent;
  const backoffMs = Math.min(30_000, 1000 * 2 ** (claimed.media_download_attempts - 1));
  await sql`
    update messages
    set media_download_status = ${exhausted ? 'failed' : 'pending'},
        media_download_error = ${message},
        media_download_after = ${new Date(Date.now() + backoffMs)},
        media_download_lease_owner = null,
        media_download_lease_until = null,
        updated_at = now()
    where id = ${claimed.id}
      and media_download_status = 'downloading'
      and media_download_lease_owner = ${workerId}
  `.execute(db);
}

async function downloadMedia(mediaUrl: string): Promise<{ bytes: Buffer; mimeType: string }> {
  const base = new URL(gatewayUrl);
  let url: URL;
  try {
    url = new URL(mediaUrl, base);
  } catch {
    throw new Error('Rejected media URL: malformed URL');
  }
  if (
    url.origin !== base.origin ||
    !url.pathname.startsWith('/media/') ||
    url.username.length > 0 ||
    url.password.length > 0
  ) {
    throw new Error('Rejected media URL: media must be served by the configured gateway');
  }

  const response = await fetch(url, {
    signal: AbortSignal.timeout(12_000),
    redirect: 'error',
  });
  if (!response.ok) throw new Error(`HTTP ${response.status} downloading media`);
  const declaredLength = Number(response.headers.get('content-length'));
  if (Number.isFinite(declaredLength) && declaredLength > maxMediaBytes) {
    throw new Error(`Media exceeds the ${maxMediaBytes}-byte size limit`);
  }
  if (!response.body) throw new Error('Media response has no body');

  const reader = response.body.getReader();
  const chunks: Buffer[] = [];
  let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > maxMediaBytes) {
      await reader.cancel();
      throw new Error(`Media exceeds the ${maxMediaBytes}-byte size limit`);
    }
    chunks.push(Buffer.from(value));
  }
  const mimeType = (response.headers.get('content-type') ?? 'application/octet-stream')
    .split(';', 1)[0]!
    .trim()
    .toLowerCase();
  return {
    bytes: Buffer.concat(chunks, size),
    mimeType: supportedMimeTypes.has(mimeType) ? mimeType : 'application/octet-stream',
  };
}

const supportedMimeTypes = new Set([
  'image/jpeg',
  'image/png',
  'image/gif',
  'image/webp',
  'audio/mpeg',
  'audio/ogg',
  'video/mp4',
  'application/pdf',
]);

function extensionForMimeType(mimeType: string): string {
  const known: Record<string, string> = {
    'image/jpeg': 'jpg',
    'image/png': 'png',
    'image/gif': 'gif',
    'image/webp': 'webp',
    'audio/mpeg': 'mp3',
    'audio/ogg': 'ogg',
    'video/mp4': 'mp4',
    'application/pdf': 'pdf',
  };
  return known[mimeType] ?? 'bin';
}

function resolveMediaPath(relativePath: string): string {
  if (dirname(relativePath) !== 'media' || extname(relativePath).length === 0) {
    throw new Error('Invalid persisted media path');
  }
  return join(mediaDirectory, relativePath.slice('media/'.length));
}

function parsePositiveInteger(value: string | undefined, fallback: number, max: number): number {
  if (!value) return fallback;
  const parsed = Number.parseInt(value, 10);
  return Number.isSafeInteger(parsed) && parsed > 0 ? Math.min(parsed, max) : fallback;
}
