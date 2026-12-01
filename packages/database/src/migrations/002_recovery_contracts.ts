import { sql, type Migration } from 'kysely';

const upStatements = [
  `ALTER TABLE agent_steps ADD COLUMN tool_use_id text`,
  `CREATE UNIQUE INDEX agent_steps_tool_use_id_uq
    ON agent_steps(agent_run_id, tool_use_id) WHERE tool_use_id IS NOT NULL`,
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
  `CREATE TRIGGER messages_capture_version
    AFTER INSERT OR UPDATE ON messages
    FOR EACH ROW EXECUTE FUNCTION capture_message_version()`,
  `INSERT INTO message_versions(message_id, valid_from_seq, sent_at, local_message_id, snapshot)
    SELECT message.id, counter.value, COALESCE(message.sent_at, message.received_at), message.id,
      jsonb_build_object(
        'gateway_msg_id', message.gateway_msg_id,
        'client_msg_id', message.client_msg_id,
        'sender_platform_user_id', message.sender_platform_user_id,
        'is_own', message.is_own,
        'text', message.text,
        'delivery_status', message.delivery_status,
        'error_code', message.error_code,
        'received_at', message.received_at,
        'created_at', message.created_at
      )
    FROM messages AS message CROSS JOIN ws_event_counter AS counter
    WHERE counter.id = 1
    ON CONFLICT (message_id, valid_from_seq) DO NOTHING`,
] as const;

const downStatements = [
  `DROP TRIGGER IF EXISTS messages_capture_version ON messages`,
  `DROP FUNCTION IF EXISTS capture_message_version()`,
  `DROP INDEX IF EXISTS agent_steps_tool_use_id_uq`,
  `ALTER TABLE agent_steps DROP COLUMN IF EXISTS tool_use_id`,
] as const;

async function runStatements(db: Parameters<Migration['up']>[0], statements: readonly string[]) {
  for (const statement of statements) {
    await sql.raw(statement).execute(db);
  }
}

export const recoveryContractsMigration: Migration = {
  up: async (db) => runStatements(db, upStatements),
  down: async (db) => runStatements(db, downStatements),
};
