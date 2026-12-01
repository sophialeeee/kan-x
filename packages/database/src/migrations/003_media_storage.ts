import { sql, type Migration } from 'kysely';

const upStatements = [
  `ALTER TABLE messages
    ADD COLUMN media_url text,
    ADD COLUMN local_file_path text,
    ADD COLUMN media_mime_type text,
    ADD COLUMN media_download_error text,
    ADD COLUMN media_download_status text NOT NULL DEFAULT 'none'
      CHECK (media_download_status IN ('none', 'pending', 'downloading', 'complete', 'failed')),
    ADD COLUMN media_download_attempts integer NOT NULL DEFAULT 0
      CHECK (media_download_attempts >= 0),
    ADD COLUMN media_download_after timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN media_download_lease_owner text,
    ADD COLUMN media_download_lease_until timestamptz`,
  `CREATE INDEX messages_media_download_idx
    ON messages(media_download_after, received_at)
    WHERE media_download_status IN ('pending', 'downloading')`,
  `CREATE TABLE agent_media_references (
    agent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    message_id uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(agent_run_id, message_id)
  )`,
  `CREATE INDEX agent_media_references_message_idx ON agent_media_references(message_id)`,
  `CREATE TABLE media_cleanup_jobs (
    local_file_path text PRIMARY KEY,
    attempts integer NOT NULL DEFAULT 0,
    run_after timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE OR REPLACE FUNCTION capture_message_version() RETURNS trigger AS $$
    DECLARE next_seq bigint;
    BEGIN
      UPDATE ws_event_counter SET value = value + 1 WHERE id = 1 RETURNING value INTO next_seq;
      INSERT INTO message_versions(message_id, valid_from_seq, sent_at, local_message_id, snapshot)
      VALUES (
        NEW.id,
        next_seq,
        COALESCE(NEW.sent_at, NEW.received_at),
        NEW.id,
        jsonb_build_object(
          'gateway_msg_id', NEW.gateway_msg_id,
          'client_msg_id', NEW.client_msg_id,
          'sender_platform_user_id', NEW.sender_platform_user_id,
          'is_own', NEW.is_own,
          'text', NEW.text,
          'delivery_status', NEW.delivery_status,
          'error_code', NEW.error_code,
          'received_at', NEW.received_at,
          'created_at', NEW.created_at,
          'local_file_path', NEW.local_file_path,
          'media_mime_type', NEW.media_mime_type,
          'media_download_error', NEW.media_download_error,
          'media_download_status', NEW.media_download_status
        )
      )
      ON CONFLICT (message_id, valid_from_seq) DO UPDATE SET
        sent_at = excluded.sent_at,
        snapshot = excluded.snapshot;
      RETURN NEW;
    END;
  $$ LANGUAGE plpgsql`,
] as const;

const downStatements = [
  `CREATE OR REPLACE FUNCTION capture_message_version() RETURNS trigger AS $$
    DECLARE next_seq bigint;
    BEGIN
      UPDATE ws_event_counter SET value = value + 1 WHERE id = 1 RETURNING value INTO next_seq;
      INSERT INTO message_versions(message_id, valid_from_seq, sent_at, local_message_id, snapshot)
      VALUES (
        NEW.id,
        next_seq,
        COALESCE(NEW.sent_at, NEW.received_at),
        NEW.id,
        jsonb_build_object(
          'gateway_msg_id', NEW.gateway_msg_id,
          'client_msg_id', NEW.client_msg_id,
          'sender_platform_user_id', NEW.sender_platform_user_id,
          'is_own', NEW.is_own,
          'text', NEW.text,
          'delivery_status', NEW.delivery_status,
          'error_code', NEW.error_code,
          'received_at', NEW.received_at,
          'created_at', NEW.created_at
        )
      )
      ON CONFLICT (message_id, valid_from_seq) DO UPDATE SET
        sent_at = excluded.sent_at,
        snapshot = excluded.snapshot;
      RETURN NEW;
    END;
  $$ LANGUAGE plpgsql`,
  `DROP TABLE IF EXISTS media_cleanup_jobs`,
  `DROP TABLE IF EXISTS agent_media_references`,
  `DROP INDEX IF EXISTS messages_media_download_idx`,
  `ALTER TABLE messages
    DROP COLUMN IF EXISTS media_download_lease_until,
    DROP COLUMN IF EXISTS media_download_lease_owner,
    DROP COLUMN IF EXISTS media_download_after,
    DROP COLUMN IF EXISTS media_download_attempts,
    DROP COLUMN IF EXISTS media_download_status,
    DROP COLUMN IF EXISTS media_mime_type,
    DROP COLUMN IF EXISTS media_download_error,
    DROP COLUMN IF EXISTS local_file_path,
    DROP COLUMN IF EXISTS media_url`,
] as const;

async function runStatements(db: Parameters<Migration['up']>[0], statements: readonly string[]) {
  for (const statement of statements) await sql.raw(statement).execute(db);
}

export const mediaStorageMigration: Migration = {
  up: async (db) => runStatements(db, upStatements),
  down: async (db) => runStatements(db, downStatements),
};
