import {
  Kysely,
  PostgresDialect,
  sql,
  type Generated,
  type Selectable,
  type Transaction,
} from 'kysely';
import { Pool } from 'pg';

export interface UsersTable {
  id: Generated<string>;
  username: string;
  password_hash: string;
  role: 'admin' | 'viewer';
  created_at: Generated<Date>;
}

export interface KyselyMigrationTable {
  name: string;
  timestamp: string;
}

export interface KyselyMigrationLockTable {
  id: number;
  is_locked: number;
}

export interface AccessTokensTable {
  token_hash: string;
  user_id: string;
  session_id: string;
  expires_at: Date;
  revoked_at: Date | null;
  created_at: Generated<Date>;
}

export interface AuthSessionsTable {
  id: Generated<string>;
  user_id: string;
  expires_at: Date;
  revoked_at: Date | null;
  created_at: Generated<Date>;
}

export interface RefreshTokensTable {
  token_hash: string;
  session_id: string;
  expires_at: Date;
  used_at: Date | null;
  replaced_by_hash: string | null;
  created_at: Generated<Date>;
}

export interface AccountsTable {
  id: Generated<string>;
  name: string;
  status: Generated<string>;
  platform_user_id: string | null;
  rate_limited_until: Date | null;
  version: Generated<number>;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface AccountTransitionsTable {
  id: Generated<string>;
  account_id: string;
  from_status: string;
  to_status: string;
  source: string;
  actor_user_id: string | null;
  created_at: Generated<Date>;
}

export interface WsEventsTable {
  seq: Generated<string>;
  type: string;
  payload: unknown;
  created_at: Generated<Date>;
}

export interface GroupsTable {
  id: Generated<string>;
  gateway_group_id: string | null;
  name: string;
  creator_account_id: string | null;
  status: string;
  agent_enabled: boolean;
  auto_kick_enabled: boolean;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface GroupMembersTable {
  id: Generated<string>;
  group_id: string;
  account_id: string | null;
  platform_user_id: string;
  display_name: string | null;
  role: string;
  joined_at: Date | null;
  left_at: Date | null;
  created_at: Generated<Date>;
}

export interface MessagesTable {
  id: Generated<string>;
  group_id: string;
  gateway_msg_id: string | null;
  client_msg_id: string | null;
  sender_account_id: string | null;
  sender_platform_user_id: string | null;
  text: string;
  sent_at: Date | null;
  received_at: Generated<Date>;
  is_own: boolean;
  delivery_status: string;
  error_code: string | null;
  media_url: Generated<string | null>;
  local_file_path: Generated<string | null>;
  media_mime_type: Generated<string | null>;
  media_download_error: Generated<string | null>;
  media_download_status: Generated<string>;
  media_download_attempts: Generated<number>;
  media_download_after: Generated<Date>;
  media_download_lease_owner: Generated<string | null>;
  media_download_lease_until: Generated<Date | null>;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface JobTable {
  id: Generated<string>;
  job_type: string;
  status: string;
  payload: unknown;
  result: unknown | null;
  errors: unknown;
  attempts: Generated<number>;
  max_attempts: Generated<number>;
  run_after: Generated<Date>;
  lease_owner: string | null;
  lease_until: Date | null;
  fencing_generation: Generated<number>;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface SequenceRunStepsTable {
  id: Generated<string>;
  run_id: string;
  step_index: number;
  status: string;
  scheduled_at: Date;
  resolved_vars: unknown;
  variable_sources: unknown;
  message_id: string | null;
  error_code: string | null;
  completed_at: Date | null;
}

export interface SequencesTable {
  id: Generated<string>;
  name: string;
  created_by: string | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface SequenceStepsTable {
  id: Generated<string>;
  sequence_id: string;
  step_index: number;
  account_role: string;
  content_template: string;
  delay_ms: number;
  step_vars: unknown;
}

export interface SequenceRunsTable {
  id: Generated<string>;
  sequence_id: string;
  group_id: string;
  status: string;
  vars_snapshot: unknown;
  started_at: Generated<Date>;
  finished_at: Date | null;
}

export interface WorkerLeasesTable {
  lease_name: string;
  owner_id: string;
  lease_until: Date;
  generation: Generated<number>;
  updated_at: Generated<Date>;
}

export interface WsEventCounterTable {
  id: 1;
  value: string;
}

export interface AgentStepTable {
  id: Generated<string>;
  agent_run_id: string;
  turn_no: number;
  tool_use_id: string | null;
  step_type: string;
  tool_name: string | null;
  input: unknown | null;
  result: unknown | null;
  audit_decision: string | null;
  error_code: string | null;
  raw_response: string | null;
  truncated: Generated<boolean>;
  created_at: Generated<Date>;
}

export interface AgentToolExecutionsTable {
  id: Generated<string>;
  agent_run_id: string;
  idempotency_key: string;
  tool_name: string;
  input_hash: string;
  state: string;
  result: unknown | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

export interface AgentMediaReferencesTable {
  agent_run_id: string;
  message_id: string;
  created_at: Generated<Date>;
}

export interface MediaCleanupJobsTable {
  local_file_path: string;
  attempts: Generated<number>;
  run_after: Generated<Date>;
  created_at: Generated<Date>;
}

export interface Database {
  kysely_migration: KyselyMigrationTable;
  kysely_migration_lock: KyselyMigrationLockTable;
  users: UsersTable;
  auth_sessions: AuthSessionsTable;
  access_tokens: AccessTokensTable;
  refresh_tokens: RefreshTokensTable;
  accounts: AccountsTable;
  account_transitions: AccountTransitionsTable;
  groups: GroupsTable;
  group_members: GroupMembersTable;
  messages: MessagesTable;
  jobs: JobTable;
  sequence_run_steps: SequenceRunStepsTable;
  sequences: SequencesTable;
  sequence_steps: SequenceStepsTable;
  sequence_runs: SequenceRunsTable;
  worker_leases: WorkerLeasesTable;
  ws_events: WsEventsTable;
  ws_event_counter: WsEventCounterTable;
  agent_steps: AgentStepTable;
  agent_tool_executions: AgentToolExecutionsTable;
  agent_media_references: AgentMediaReferencesTable;
  media_cleanup_jobs: MediaCleanupJobsTable;
}

/** Allocate a PostgreSQL BIGINT event sequence without relying on JS number precision. */
export async function nextWsEventSequence(trx: Transaction<Database>): Promise<string> {
  const result = await sql<{ value: string }>`
    update ws_event_counter
    set value = value + 1
    where id = 1
    returning value::text as value
  `.execute(trx);
  const sequence = result.rows[0]?.value;
  if (!sequence || !/^\d+$/.test(sequence)) {
    throw new Error('WebSocket event counter is invalid');
  }
  return sequence;
}

export type User = Selectable<UsersTable>;
export type AccountRow = Selectable<AccountsTable>;
export const CURRENT_SCHEMA_VERSION = '003_media_storage';

let database: Kysely<Database> | undefined;

export function getDatabase(databaseUrl = process.env.DATABASE_URL): Kysely<Database> {
  if (!databaseUrl) {
    throw new Error('DATABASE_URL is required');
  }

  if (!database) {
    database = new Kysely<Database>({
      dialect: new PostgresDialect({
        pool: new Pool({ connectionString: databaseUrl, max: 10 }),
      }),
    });
  }

  return database;
}

export async function closeDatabase(): Promise<void> {
  if (database) {
    await database.destroy();
    database = undefined;
  }
}
