import { sql, type Migration } from 'kysely';

const upStatements = [
  `CREATE SCHEMA mock_gateway`,
  `CREATE SCHEMA mock_agent`,
  `CREATE TABLE users (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    role text NOT NULL CHECK (role IN ('admin', 'viewer')),
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE auth_sessions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX auth_sessions_user_id_idx ON auth_sessions(user_id)`,
  `CREATE TABLE access_tokens (
    token_hash char(64) PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    session_id uuid NOT NULL REFERENCES auth_sessions(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX access_tokens_session_id_idx ON access_tokens(session_id)`,
  `CREATE TABLE refresh_tokens (
    token_hash char(64) PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES auth_sessions(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    replaced_by_hash char(64),
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX refresh_tokens_session_id_idx ON refresh_tokens(session_id)`,
  `CREATE TABLE accounts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE,
    status text NOT NULL DEFAULT 'idle' CHECK (status IN ('idle', 'online', 'rate_limited', 'disconnected', 'suspended', 'session_expired')),
    platform_user_id text UNIQUE,
    rate_limited_until timestamptz,
    version integer NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE account_transitions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id uuid NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    from_status text NOT NULL,
    to_status text NOT NULL,
    source text NOT NULL,
    actor_user_id uuid REFERENCES users(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX account_transitions_account_time_idx ON account_transitions(account_id, created_at DESC)`,
  `CREATE TABLE groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    gateway_group_id text UNIQUE,
    name text NOT NULL,
    creator_account_id uuid REFERENCES accounts(id) ON DELETE SET NULL,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'unreachable', 'left')),
    agent_enabled boolean NOT NULL DEFAULT false,
    auto_kick_enabled boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE group_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    group_id uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    account_id uuid REFERENCES accounts(id) ON DELETE SET NULL,
    platform_user_id text NOT NULL,
    display_name text,
    role text NOT NULL DEFAULT 'member' CHECK (role IN ('creator', 'admin', 'member')),
    joined_at timestamptz,
    left_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (group_id, platform_user_id)
  )`,
  `CREATE INDEX group_members_account_idx ON group_members(account_id) WHERE left_at IS NULL`,
  `CREATE TABLE messages (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    group_id uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    gateway_msg_id text,
    client_msg_id text UNIQUE,
    sender_account_id uuid REFERENCES accounts(id) ON DELETE SET NULL,
    sender_platform_user_id text,
    text text NOT NULL,
    sent_at timestamptz,
    received_at timestamptz NOT NULL DEFAULT now(),
    is_own boolean NOT NULL DEFAULT false,
    delivery_status text NOT NULL DEFAULT 'sent' CHECK (delivery_status IN ('queued', 'dispatching', 'accepted', 'sent', 'failed', 'cancelled', 'unknown')),
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE UNIQUE INDEX messages_group_gateway_id_uq ON messages(group_id, gateway_msg_id) WHERE gateway_msg_id IS NOT NULL`,
  `CREATE INDEX messages_group_order_idx ON messages(group_id, sent_at DESC, id DESC)`,
  `CREATE TABLE message_send_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    attempt_no integer NOT NULL CHECK (attempt_no > 0),
    state text NOT NULL CHECK (state IN ('dispatching', 'accepted', 'unknown', 'sent', 'failed')),
    fencing_generation bigint NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    response_code integer,
    error_code text,
    UNIQUE(message_id, attempt_no)
  )`,
  `CREATE TABLE account_operations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id uuid NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    operation_type text NOT NULL,
    state text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    lease_owner text,
    lease_until timestamptz,
    fencing_generation bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX account_operations_pending_idx ON account_operations(account_id, created_at) WHERE state IN ('queued', 'running', 'unknown')`,
  `CREATE TABLE message_versions (
    message_id uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    valid_from_seq bigint NOT NULL,
    sent_at timestamptz,
    local_message_id uuid NOT NULL,
    snapshot jsonb NOT NULL,
    PRIMARY KEY(message_id, valid_from_seq)
  )`,
  `CREATE INDEX message_versions_snapshot_idx ON message_versions(valid_from_seq, sent_at DESC, local_message_id DESC)`,
  `CREATE TABLE gateway_events (
    event_id bigint PRIMARY KEY,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    error_text text
  )`,
  `CREATE INDEX gateway_events_pending_idx ON gateway_events(received_at, event_id) WHERE processed_at IS NULL`,
  `CREATE TABLE gateway_checkpoints (
    consumer_name text PRIMARY KEY,
    safe_event_id bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type text NOT NULL,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled', 'create_result_unknown')),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    result jsonb,
    errors jsonb NOT NULL DEFAULT '[]'::jsonb,
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 5,
    run_after timestamptz NOT NULL DEFAULT now(),
    lease_owner text,
    lease_until timestamptz,
    fencing_generation bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX jobs_claim_idx ON jobs(run_after, created_at) WHERE status IN ('queued', 'running')`,
  `CREATE TABLE job_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id uuid NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    step_index integer NOT NULL,
    step_type text NOT NULL,
    status text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    result jsonb,
    error_code text,
    started_at timestamptz,
    completed_at timestamptz,
    UNIQUE(job_id, step_index)
  )`,
  `CREATE TABLE worker_leases (
    lease_name text PRIMARY KEY,
    owner_id text NOT NULL,
    lease_until timestamptz NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE sequences (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    created_by uuid REFERENCES users(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE sequence_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    sequence_id uuid NOT NULL REFERENCES sequences(id) ON DELETE CASCADE,
    step_index integer NOT NULL,
    account_role text NOT NULL CHECK (account_role IN ('admin', 'member')),
    content_template text NOT NULL,
    delay_ms integer NOT NULL DEFAULT 0 CHECK (delay_ms >= 0),
    step_vars jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE(sequence_id, step_index)
  )`,
  `CREATE TABLE sequence_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    sequence_id uuid NOT NULL REFERENCES sequences(id) ON DELETE RESTRICT,
    group_id uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'stopped')),
    vars_snapshot jsonb NOT NULL DEFAULT '{}'::jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
  )`,
  `CREATE UNIQUE INDEX sequence_runs_one_running_per_group ON sequence_runs(group_id) WHERE status = 'running'`,
  `CREATE TABLE sequence_run_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL REFERENCES sequence_runs(id) ON DELETE CASCADE,
    step_index integer NOT NULL,
    status text NOT NULL CHECK (status IN ('scheduled', 'queued', 'sent', 'skipped', 'failed')),
    scheduled_at timestamptz NOT NULL,
    resolved_vars jsonb NOT NULL DEFAULT '{}'::jsonb,
    variable_sources jsonb NOT NULL DEFAULT '{}'::jsonb,
    message_id uuid REFERENCES messages(id) ON DELETE SET NULL,
    error_code text,
    completed_at timestamptz,
    UNIQUE(run_id, step_index)
  )`,
  `CREATE TABLE agent_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id text NOT NULL UNIQUE,
    group_id uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'blocked', 'cancelled')),
    finish_reason text,
    summary text,
    trigger_message_ids uuid[] NOT NULL DEFAULT '{}',
    active_ms integer NOT NULL DEFAULT 0,
    protocol_error_count integer NOT NULL DEFAULT 0,
    step_count integer NOT NULL DEFAULT 0,
    lease_owner text,
    lease_until timestamptz,
    fencing_generation bigint NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
  )`,
  `CREATE UNIQUE INDEX agent_runs_one_running_per_group ON agent_runs(group_id) WHERE status = 'running'`,
  `CREATE TABLE agent_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    turn_no integer NOT NULL,
    step_type text NOT NULL,
    tool_name text,
    input jsonb,
    result jsonb,
    audit_decision text,
    error_code text,
    raw_response text,
    truncated boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(agent_run_id, turn_no)
  )`,
  `CREATE TABLE agent_transcripts (
    agent_run_id uuid PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
    transcript jsonb NOT NULL DEFAULT '[]'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE agent_turn_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    turn_no integer NOT NULL,
    request_snapshot jsonb NOT NULL,
    state text NOT NULL,
    deadline_at timestamptz NOT NULL,
    response jsonb,
    response_text text,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    UNIQUE(agent_run_id, turn_no)
  )`,
  `CREATE TABLE agent_tool_executions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    idempotency_key text NOT NULL,
    tool_name text NOT NULL,
    input_hash char(64) NOT NULL,
    state text NOT NULL,
    result jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(agent_run_id, idempotency_key)
  )`,
  `CREATE TABLE pending_agent_triggers (
    agent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    message_id uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(agent_run_id, message_id)
  )`,
  `CREATE TABLE ws_event_counter (id integer PRIMARY KEY CHECK (id = 1), value bigint NOT NULL)`,
  `INSERT INTO ws_event_counter(id, value) VALUES (1, 0)`,
  `CREATE TABLE ws_events (
    seq bigint PRIMARY KEY,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX ws_events_created_at_idx ON ws_events(created_at)`,
  `CREATE TABLE mock_gateway.accounts (
    account_key text PRIMARY KEY,
    platform_user_id text NOT NULL UNIQUE,
    online boolean NOT NULL DEFAULT false,
    scenario jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE mock_gateway.groups (
    group_id text PRIMARY KEY,
    name text NOT NULL,
    creator_id text NOT NULL,
    members jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE mock_gateway.messages (
    msg_id text PRIMARY KEY,
    group_id text NOT NULL REFERENCES mock_gateway.groups(group_id) ON DELETE CASCADE,
    client_msg_id text NOT NULL,
    sender_id text NOT NULL,
    text text NOT NULL,
    sent_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE INDEX mock_gateway_messages_client_idx ON mock_gateway.messages(group_id, client_msg_id, sent_at, msg_id)`,
  `CREATE TABLE mock_gateway.events (
    event_id bigserial PRIMARY KEY,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE mock_gateway.scenarios (
    scenario_key text PRIMARY KEY,
    scenario jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE mock_gateway.invites (
    group_id text PRIMARY KEY REFERENCES mock_gateway.groups(group_id) ON DELETE CASCADE,
    invite_link text NOT NULL UNIQUE,
    ready_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
  )`,
  `CREATE TABLE mock_agent.sessions (
    run_id text PRIMARY KEY,
    transcript jsonb NOT NULL DEFAULT '[]'::jsonb,
    scenario jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE mock_agent.audit_records (
    id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    tool_use_id text NOT NULL,
    tool_name text NOT NULL,
    input jsonb NOT NULL,
    decision text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(run_id, tool_use_id)
  )`,
];

const downStatements = [
  `DROP SCHEMA mock_agent CASCADE`,
  `DROP SCHEMA mock_gateway CASCADE`,
  `DROP TABLE ws_events CASCADE`,
  `DROP TABLE ws_event_counter CASCADE`,
  `DROP TABLE pending_agent_triggers CASCADE`,
  `DROP TABLE agent_tool_executions CASCADE`,
  `DROP TABLE agent_turn_attempts CASCADE`,
  `DROP TABLE agent_transcripts CASCADE`,
  `DROP TABLE agent_steps CASCADE`,
  `DROP TABLE agent_runs CASCADE`,
  `DROP TABLE sequence_run_steps CASCADE`,
  `DROP TABLE sequence_runs CASCADE`,
  `DROP TABLE sequence_steps CASCADE`,
  `DROP TABLE sequences CASCADE`,
  `DROP TABLE worker_leases CASCADE`,
  `DROP TABLE job_steps CASCADE`,
  `DROP TABLE jobs CASCADE`,
  `DROP TABLE gateway_checkpoints CASCADE`,
  `DROP TABLE gateway_events CASCADE`,
  `DROP TABLE message_versions CASCADE`,
  `DROP TABLE account_operations CASCADE`,
  `DROP TABLE message_send_attempts CASCADE`,
  `DROP TABLE messages CASCADE`,
  `DROP TABLE group_members CASCADE`,
  `DROP TABLE groups CASCADE`,
  `DROP TABLE account_transitions CASCADE`,
  `DROP TABLE accounts CASCADE`,
  `DROP TABLE refresh_tokens CASCADE`,
  `DROP TABLE access_tokens CASCADE`,
  `DROP TABLE auth_sessions CASCADE`,
  `DROP TABLE users CASCADE`,
];

async function runStatements(db: Parameters<Migration['up']>[0], statements: readonly string[]) {
  for (const statement of statements) {
    await sql.raw(statement).execute(db);
  }
}

export const initialMigration: Migration = {
  up: async (db) => runStatements(db, upStatements),
  down: async (db) => runStatements(db, downStatements),
};
