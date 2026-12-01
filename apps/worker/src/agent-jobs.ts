import { createHash, randomUUID } from 'node:crypto';
import { getDatabase, type Database } from '@platform/database';
import { sql, type Transaction } from 'kysely';
import { z } from 'zod';
import { appendWsEvent, createAgentRun } from './gateway-events.js';

const db = getDatabase();
const agentUrl = process.env.AGENT_URL ?? 'http://localhost:4002';
const gatewayUrl = process.env.GATEWAY_URL ?? 'http://localhost:4001';
const runLeaseMs = 30_000;
const turnTimeoutMs = 12_000;
const activeBudgetMs = 60_000;
const maxTurns = 12;
const maxToolResultBytes = 8 * 1024;
type DbTransaction = Transaction<Database>;

type AgentRun = {
  id: string;
  run_id: string;
  group_id: string;
  step_count: number;
  protocol_error_count: number;
  active_ms: number;
};
type ToolUse = { id: string; name: string; input: Record<string, unknown> };
type ToolOutcome = { result: unknown; auditDecision: string | null; blocked?: boolean };

const AgentTurnSchema = z.object({
  stop_reason: z.enum(['end_turn', 'tool_use']),
  content: z.array(z.unknown()).length(1),
});
const TextBlockSchema = z.object({ type: z.literal('text'), text: z.string() });
const ToolUseSchema = z.object({
  type: z.literal('tool_use'),
  id: z.string().min(1),
  name: z.string().min(1),
  input: z.record(z.string(), z.unknown()),
});

const tools = [
  {
    name: 'get_recent_messages',
    description: 'Read recent messages in the current group.',
    input_schema: {
      type: 'object',
      properties: { limit: { type: 'integer', minimum: 1, maximum: 50 } },
      required: ['limit'],
      additionalProperties: false,
    },
  },
  {
    name: 'send_message',
    description: 'Send a message as an online service account.',
    input_schema: {
      type: 'object',
      properties: {
        text: { type: 'string', minLength: 1, maxLength: 2000 },
        idempotency_key: { type: 'string', minLength: 1, maxLength: 128 },
      },
      required: ['text', 'idempotency_key'],
      additionalProperties: false,
    },
  },
  {
    name: 'kick_user',
    description: 'Remove a member when automatic moderation is enabled.',
    input_schema: {
      type: 'object',
      properties: {
        platform_user_id: { type: 'string', minLength: 1 },
        reason: { type: 'string', minLength: 1, maxLength: 500 },
      },
      required: ['platform_user_id', 'reason'],
      additionalProperties: false,
    },
  },
  {
    name: 'finish',
    description: 'Complete the current run with a short summary.',
    input_schema: {
      type: 'object',
      properties: { summary: { type: 'string', maxLength: 1000 } },
      required: ['summary'],
      additionalProperties: false,
    },
  },
] as const;

export async function processOneAgentRun(workerId: string): Promise<void> {
  const run = await claimAgentRun(workerId);
  if (!run) return;

  const startedAt = Date.now();
  try {
    const group = await sql<{
      status: string;
      agent_enabled: boolean;
      auto_kick_enabled: boolean;
      gateway_group_id: string | null;
    }>`
      select status, agent_enabled, auto_kick_enabled, gateway_group_id
      from groups where id = ${run.group_id}
    `.execute(db);
    const groupRow = group.rows[0];
    if (!groupRow || groupRow.status !== 'active' || !groupRow.agent_enabled) {
      await finishRun(run, workerId, 'cancelled', 'group_unavailable', null);
      return;
    }
    if (run.step_count >= maxTurns) {
      await finishRun(run, workerId, 'failed', 'step_limit', null);
      return;
    }
    if (run.active_ms >= activeBudgetMs) {
      await finishRun(run, workerId, 'failed', 'active_budget_exceeded', null);
      return;
    }

    const turnNo = run.step_count + 1;
    const priorAttempt = await sql<{
      state: string;
      response: unknown | null;
      response_text: string | null;
    }>`
      select state, response, response_text from agent_turn_attempts
      where agent_run_id = ${run.id} and turn_no = ${turnNo}
    `.execute(db);
    let responseValue: unknown;
    let rawResponse = '';
    if (priorAttempt.rows[0]?.state === 'received') {
      responseValue = priorAttempt.rows[0].response;
      rawResponse = priorAttempt.rows[0].response_text ?? '';
    } else if (priorAttempt.rows[0]) {
      await recordProtocolError(
        run,
        workerId,
        turnNo,
        'TURN_TIMEOUT',
        'Agent turn was interrupted.',
        '',
        Date.now() - startedAt,
      );
      return;
    } else {
      const transcript = await sql<{ transcript: unknown[] }>`
        select transcript from agent_transcripts where agent_run_id = ${run.id}
      `.execute(db);
      const messages = transcript.rows[0]?.transcript ?? [];
      const requestBody = { runId: run.run_id, tools, messages };
      await sql`
        insert into agent_turn_attempts(agent_run_id, turn_no, request_snapshot, state, deadline_at)
        values (
          ${run.id}, ${turnNo}, ${JSON.stringify(requestBody)}::jsonb,
          'dispatching', now() + (${turnTimeoutMs} * interval '1 millisecond')
        )
      `.execute(db);

      let response: Response;
      try {
        response = await fetch(`${agentUrl}/agent/turn`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(requestBody),
          signal: AbortSignal.timeout(turnTimeoutMs),
        });
      } catch {
        await recordProtocolError(
          run,
          workerId,
          turnNo,
          'TURN_TIMEOUT',
          'Agent turn timed out.',
          '',
          Date.now() - startedAt,
        );
        return;
      }
      const responseBody = await response.text();
      rawResponse = responseBody.slice(0, 2_000);
      if (responseBody.length > 64_000) {
        await persistReceivedAttempt(run.id, turnNo, null, rawResponse, 'invalid');
        await recordProtocolError(
          run,
          workerId,
          turnNo,
          'BAD_JSON',
          'Agent response exceeded the size limit.',
          rawResponse,
          Date.now() - startedAt,
        );
        return;
      }
      try {
        responseValue = JSON.parse(responseBody) as unknown;
      } catch {
        await persistReceivedAttempt(run.id, turnNo, null, rawResponse, 'invalid');
        await recordProtocolError(
          run,
          workerId,
          turnNo,
          'BAD_JSON',
          'Agent returned invalid JSON.',
          rawResponse,
          Date.now() - startedAt,
        );
        return;
      }
      await persistReceivedAttempt(
        run.id,
        turnNo,
        response.ok ? responseValue : null,
        rawResponse,
        response.ok ? 'received' : 'http_error',
      );
      if (!response.ok) {
        await recordProtocolError(
          run,
          workerId,
          turnNo,
          'BAD_JSON',
          `Agent returned HTTP ${response.status}.`,
          rawResponse,
          Date.now() - startedAt,
        );
        return;
      }
    }

    const parsed = AgentTurnSchema.safeParse(responseValue);
    if (!parsed.success) {
      await recordProtocolError(
        run,
        workerId,
        turnNo,
        'BAD_JSON',
        'Agent response shape was invalid.',
        rawResponse,
        Date.now() - startedAt,
      );
      return;
    }
    const block = parsed.data.content[0];
    if (parsed.data.stop_reason === 'end_turn') {
      const text = TextBlockSchema.safeParse(block);
      if (!text.success) {
        await recordProtocolError(
          run,
          workerId,
          turnNo,
          'BAD_JSON',
          'end_turn requires one text block.',
          rawResponse,
          Date.now() - startedAt,
        );
        return;
      }
      await persistTextTurn(
        run,
        workerId,
        turnNo,
        text.data.text,
        rawResponse,
        Date.now() - startedAt,
      );
      return;
    }

    const toolUse = ToolUseSchema.safeParse(block);
    if (!toolUse.success) {
      await recordProtocolError(
        run,
        workerId,
        turnNo,
        'BAD_JSON',
        'tool_use requires one valid tool block.',
        rawResponse,
        Date.now() - startedAt,
      );
      return;
    }
    const duplicateToolUse = await sql<{ exists: boolean }>`
      select exists (
        select 1 from agent_steps
        where agent_run_id = ${run.id} and tool_use_id = ${toolUse.data.id}
      ) as exists
    `.execute(db);
    if (duplicateToolUse.rows[0]?.exists) {
      await recordProtocolError(
        run,
        workerId,
        turnNo,
        'DUPLICATE_TOOL_USE_ID',
        'Agent reused a tool_use.id from an earlier turn.',
        rawResponse,
        Date.now() - startedAt,
      );
      return;
    }
    if (toolUse.data.name === 'kick_user' && !groupRow.auto_kick_enabled) {
      await persistToolTurn(
        run,
        workerId,
        turnNo,
        toolUse.data,
        {
          result: toolError('POLICY_DENIED', 'Automatic member removal is disabled.'),
          auditDecision: null,
        },
        rawResponse,
        Date.now() - startedAt,
      );
      return;
    }
    const outcome = await executeTool(run, groupRow.gateway_group_id, toolUse.data);
    if (outcome.blocked) {
      await persistToolTurn(
        run,
        workerId,
        turnNo,
        toolUse.data,
        outcome,
        rawResponse,
        Date.now() - startedAt,
      );
      await finishRun(run, workerId, 'blocked', 'audit_unavailable', null);
      return;
    }
    await persistToolTurn(
      run,
      workerId,
      turnNo,
      toolUse.data,
      outcome,
      rawResponse,
      Date.now() - startedAt,
    );
    if (toolUse.data.name === 'finish') {
      const summary = z.string().max(1_000).safeParse(toolUse.data.input.summary);
      if (summary.success)
        await finishRun(run, workerId, 'succeeded', 'agent_finish', summary.data);
    }
  } catch (error) {
    console.error({ error, runId: run.run_id }, 'Agent run step failed; lease will recover');
  } finally {
    await sql`
      update agent_runs set lease_owner = null, lease_until = null
      where id = ${run.id} and lease_owner = ${workerId} and status = 'running'
    `.execute(db);
  }
}

async function claimAgentRun(workerId: string): Promise<AgentRun | null> {
  return db.transaction().execute(async (trx) => {
    const run = await sql<AgentRun>`
      select id, run_id, group_id, step_count, protocol_error_count, active_ms
      from agent_runs where status = 'running'
        and (lease_until is null or lease_until <= now())
      order by started_at asc, id asc
      for update skip locked limit 1
    `.execute(trx);
    const row = run.rows[0];
    if (!row) return null;
    await sql`
      update agent_runs set lease_owner = ${workerId},
        lease_until = now() + (${runLeaseMs} * interval '1 millisecond'),
        fencing_generation = fencing_generation + 1
      where id = ${row.id}
    `.execute(trx);
    return row;
  });
}

async function persistReceivedAttempt(
  runId: string,
  turnNo: number,
  response: unknown,
  responseText: string,
  state: string,
): Promise<void> {
  await sql`
    update agent_turn_attempts
    set state = ${state}, response = ${response === null ? null : JSON.stringify(response)}::jsonb,
        response_text = ${responseText}, completed_at = now()
    where agent_run_id = ${runId} and turn_no = ${turnNo}
  `.execute(db);
}

async function executeTool(
  run: AgentRun,
  gatewayGroupId: string | null,
  tool: ToolUse,
): Promise<ToolOutcome> {
  if (tool.name === 'get_recent_messages') {
    const requestedLimit = z.number().int().min(1).safeParse(tool.input.limit);
    if (!requestedLimit.success) {
      return {
        result: toolError('INVALID_INPUT', 'limit must be a positive integer.'),
        auditDecision: null,
      };
    }
    const limit = Math.min(requestedLimit.data, 50);
    const { selected, hasMore } = await db.transaction().execute(async (trx) => {
      const messages = await sql<{
        id: string;
        gateway_msg_id: string | null;
        client_msg_id: string | null;
        sender_platform_user_id: string | null;
        text: string;
        sent_at: Date;
        is_own: boolean;
        local_file_path: string | null;
      }>`
        select id, gateway_msg_id, client_msg_id, sender_platform_user_id, text, sent_at, is_own,
          local_file_path
        from messages where group_id = ${run.group_id}
          and delivery_status not in ('failed', 'cancelled')
        order by sent_at desc, id desc limit ${limit + 1}
        for update
      `.execute(trx);
      const hasMore = messages.rows.length > limit;
      const selected = messages.rows.slice(0, limit).reverse();
      const referencedMessages = selected.filter((message) => message.local_file_path !== null);
      if (referencedMessages.length > 0) {
        await sql`
          insert into agent_media_references(agent_run_id, message_id)
          select ${run.id}::uuid, message_id
          from unnest(${referencedMessages.map((message) => message.id)}::uuid[]) as message_id
          on conflict do nothing
        `.execute(trx);
      }
      return { selected, hasMore };
    });
    let truncated = hasMore;
    return {
      result: {
        messages: selected.map((message) => {
          if (message.text.length > 500) truncated = true;
          return {
            msgId: message.gateway_msg_id ?? message.client_msg_id ?? message.id,
            senderPlatformUserId: message.sender_platform_user_id,
            isOwn: message.is_own,
            text: message.text.slice(0, 500),
            sentAt: message.sent_at.toISOString(),
            mediaAvailable: message.local_file_path !== null,
          };
        }),
        truncated,
      },
      auditDecision: null,
    };
  }

  if (tool.name === 'send_message') {
    const input = z
      .object({
        text: z.string().trim().min(1).max(2_000),
        idempotency_key: z.string().min(1).max(128),
      })
      .safeParse(tool.input);
    if (!input.success)
      return {
        result: toolError('INVALID_INPUT', 'send_message input is invalid.'),
        auditDecision: null,
      };
    const hash = hashInput(tool.name, input.data);
    const existing = await getToolExecution(run.id, input.data.idempotency_key);
    if (existing) {
      if (existing.input_hash.trim() !== hash) {
        return {
          result: toolError('INVALID_INPUT', 'Idempotency key was reused with different input.'),
          auditDecision: null,
        };
      }
      const localMessageId = jsonString(existing.result, 'localMessageId');
      const clientMsgId = jsonString(existing.result, 'clientMsgId');
      if (localMessageId && clientMsgId) {
        return waitForAgentSend(run.id, localMessageId, clientMsgId);
      }
      return replayExecution(existing, hash);
    }
    const group = await sql<{ status: string }>`
      select status from groups where id = ${run.group_id}
    `.execute(db);
    if (group.rows[0]?.status !== 'active') {
      return {
        result: toolError('GROUP_UNREACHABLE', 'The group is not writable.'),
        auditDecision: null,
      };
    }
    const audit = await auditAction(run, tool, input.data);
    if (audit.blocked)
      return {
        result: toolError('AUDIT_REJECTED', 'The audit service could not provide a decision.'),
        auditDecision: audit.decision,
        blocked: true,
      };
    if (audit.decision !== 'pass')
      return {
        result: toolError('AUDIT_REJECTED', 'The audit service rejected this message.'),
        auditDecision: audit.decision,
      };

    const result = await db.transaction().execute(async (trx) => {
      const account = await pickSendingAccount(trx, run.group_id);
      if (!account) return null;
      const clientMsgId = randomUUID();
      const message = await trx
        .insertInto('messages')
        .values({
          group_id: run.group_id,
          client_msg_id: clientMsgId,
          sender_account_id: account.id,
          sender_platform_user_id: account.platform_user_id,
          text: input.data.text,
          sent_at: new Date(),
          received_at: new Date(),
          is_own: true,
          delivery_status: 'queued',
        })
        .returning('id')
        .executeTakeFirstOrThrow();
      const outcome = { clientMsgId, localMessageId: message.id };
      await trx
        .insertInto('agent_tool_executions')
        .values({
          agent_run_id: run.id,
          idempotency_key: input.data.idempotency_key,
          tool_name: tool.name,
          input_hash: hash,
          state: 'succeeded',
          result: outcome,
        })
        .execute();
      return outcome;
    });
    if (!result) {
      return {
        result: toolError('NO_AVAILABLE_ACCOUNT', 'No online group member can send messages.'),
        auditDecision: audit.decision,
      };
    }
    const sendOutcome = await waitForAgentSend(run.id, result.localMessageId, result.clientMsgId);
    return { ...sendOutcome, auditDecision: audit.decision };
  }

  if (tool.name === 'kick_user') {
    const input = z
      .object({ platform_user_id: z.string().min(1), reason: z.string().trim().min(1).max(500) })
      .safeParse(tool.input);
    if (!input.success || !gatewayGroupId) {
      return {
        result: toolError('INVALID_INPUT', 'kick_user requires a member id and reason.'),
        auditDecision: null,
      };
    }
    const idempotencyKey = `${tool.id}:${input.data.platform_user_id}`;
    const hash = hashInput(tool.name, input.data);
    const existing = await getToolExecution(run.id, idempotencyKey);
    if (existing?.state === 'succeeded') return replayExecution(existing, hash);
    if (existing && existing.input_hash.trim() !== hash) {
      return {
        result: toolError('INVALID_INPUT', 'Idempotency key was reused with different input.'),
        auditDecision: null,
      };
    }
    const audit = await auditAction(run, tool, input.data);
    if (audit.blocked)
      return {
        result: toolError('AUDIT_REJECTED', 'The audit service could not provide a decision.'),
        auditDecision: audit.decision,
        blocked: true,
      };
    if (audit.decision !== 'pass')
      return {
        result: toolError('AUDIT_REJECTED', 'The audit service rejected this action.'),
        auditDecision: audit.decision,
      };

    const actor = await sql<{ id: string }>`
      select a.id from group_members gm join accounts a on a.id = gm.account_id
      where gm.group_id = ${run.group_id} and gm.left_at is null and a.status = 'online'
      order by case gm.role when 'creator' then 0 when 'admin' then 1 else 2 end, a.id
      limit 1
    `.execute(db);
    if (!actor.rows[0])
      return {
        result: toolError(
          'NO_AVAILABLE_ACCOUNT',
          'No online group member can perform this action.',
        ),
        auditDecision: audit.decision,
      };

    const memberCheck = await fetch(
      `${gatewayUrl}/groups/${encodeURIComponent(gatewayGroupId)}/members`,
      { signal: AbortSignal.timeout(5_000) },
    ).catch(() => null);
    if (!memberCheck?.ok)
      return {
        result: toolError('NO_PERMISSION', 'The gateway did not allow member inspection.'),
        auditDecision: audit.decision,
      };
    const members = z
      .array(z.object({ platformUserId: z.string() }))
      .safeParse(await memberCheck.json());
    if (!members.success)
      return {
        result: toolError('NO_PERMISSION', 'The gateway returned an invalid member list.'),
        auditDecision: audit.decision,
      };
    if (!members.data.some((member) => member.platformUserId === input.data.platform_user_id)) {
      await saveToolExecution(run.id, idempotencyKey, tool.name, hash, { kicked: true });
      return { result: { kicked: true }, auditDecision: audit.decision };
    }

    await saveStartedExecution(run.id, idempotencyKey, tool.name, hash);
    const response = await fetch(
      `${gatewayUrl}/groups/${encodeURIComponent(gatewayGroupId)}/kick`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          byAccountId: actor.rows[0].id,
          platformUserId: input.data.platform_user_id,
          reason: input.data.reason,
        }),
        signal: AbortSignal.timeout(8_000),
      },
    ).catch(() => null);
    if (!response?.ok) {
      const payload = (await response?.json().catch(() => null)) as {
        error?: { code?: unknown };
      } | null;
      const code = payload?.error?.code === 'OWNER_LEFT' ? 'OWNER_LEFT' : 'NO_PERMISSION';
      return {
        result: toolError(code, 'The gateway refused to remove this member.'),
        auditDecision: audit.decision,
      };
    }
    const result = { kicked: true };
    await saveToolExecution(run.id, idempotencyKey, tool.name, hash, result);
    return { result, auditDecision: audit.decision };
  }

  if (tool.name === 'finish') {
    const input = z.object({ summary: z.string().max(1_000) }).safeParse(tool.input);
    if (!input.success)
      return {
        result: toolError('INVALID_INPUT', 'finish input is invalid.'),
        auditDecision: null,
      };
    return { result: { ok: true }, auditDecision: null };
  }

  return { result: toolError('UNKNOWN_TOOL', `Unknown tool: ${tool.name}`), auditDecision: null };
}

async function waitForAgentSend(
  runId: string,
  messageId: string,
  clientMsgId: string,
): Promise<ToolOutcome> {
  const deadline = Date.now() + 5_000;
  while (true) {
    const result = await sql<{ delivery_status: string; error_code: string | null }>`
      select delivery_status, error_code from messages where id = ${messageId}
    `.execute(db);
    const message = result.rows[0];
    if (!message) {
      return {
        result: toolError('SEND_FAILED', 'The queued message no longer exists.'),
        auditDecision: null,
      };
    }
    if (message.delivery_status === 'accepted' || message.delivery_status === 'sent') {
      const outcome = { clientMsgId, deliveryStatus: message.delivery_status };
      await sql`
        update agent_tool_executions set result = ${JSON.stringify({ ...outcome, localMessageId: messageId })}::jsonb,
          updated_at = now()
        where agent_run_id = ${runId} and result->>'localMessageId' = ${messageId}
      `.execute(db);
      return { result: outcome, auditDecision: null };
    }
    if (message.delivery_status === 'failed' || message.delivery_status === 'cancelled') {
      const code =
        message.error_code === 'GROUP_WRITE_FORBIDDEN' || message.error_code === 'GROUP_UNREACHABLE'
          ? 'GROUP_UNREACHABLE'
          : 'SEND_FAILED';
      return {
        result: toolError(
          code,
          `Message delivery ended with ${message.error_code ?? message.delivery_status}.`,
        ),
        auditDecision: null,
      };
    }
    if (Date.now() >= deadline) {
      return {
        result: toolError(
          'SEND_TIMEOUT',
          'The gateway has not confirmed delivery within 5 seconds.',
        ),
        auditDecision: null,
      };
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

function toolError(code: string, message: string): { code: string; message: string } {
  return { code, message };
}

function jsonString(value: unknown, key: string): string | null {
  if (typeof value !== 'object' || value === null || !(key in value)) return null;
  const result = (value as Record<string, unknown>)[key];
  return typeof result === 'string' ? result : null;
}

async function auditAction(
  run: AgentRun,
  tool: ToolUse,
  input: Record<string, unknown>,
): Promise<{ decision: string; blocked: boolean }> {
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      const response = await fetch(`${agentUrl}/agent/audit`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          text:
            tool.name === 'send_message'
              ? String(input.text ?? '')
              : JSON.stringify({
                  action: 'kick',
                  platform_user_id: input.platform_user_id,
                  reason: input.reason,
                }),
          groupId: run.group_id,
        }),
        signal: AbortSignal.timeout(5_000),
      });
      if (!response.ok) continue;
      const decision = z
        .object({ verdict: z.enum(['pass', 'fail']) })
        .safeParse(await response.json());
      if (decision.success) return { decision: decision.data.verdict, blocked: false };
    } catch {
      // The audit service is idempotent by run and tool-use id; retrying is safe.
    }
  }
  return { decision: 'unknown', blocked: true };
}

async function pickSendingAccount(
  trx: DbTransaction,
  groupId: string,
): Promise<{ id: string; platform_user_id: string } | null> {
  const account = await sql<{ id: string; platform_user_id: string | null }>`
    select a.id, a.platform_user_id from group_members gm
    join accounts a on a.id = gm.account_id
    where gm.group_id = ${groupId} and gm.left_at is null and a.status in ('online', 'rate_limited')
    order by case when a.status = 'online' then 0 else 1 end,
      case gm.role when 'creator' then 0 when 'admin' then 1 else 2 end, a.id
    limit 1 for update of a skip locked
  `.execute(trx);
  const row = account.rows[0];
  return row?.platform_user_id ? { id: row.id, platform_user_id: row.platform_user_id } : null;
}

async function getToolExecution(
  runId: string,
  key: string,
): Promise<{ state: string; input_hash: string; result: unknown } | null> {
  const existing = await sql<{ state: string; input_hash: string; result: unknown }>`
    select state, input_hash, result from agent_tool_executions
    where agent_run_id = ${runId} and idempotency_key = ${key}
  `.execute(db);
  return existing.rows[0] ?? null;
}

function replayExecution(
  existing: { state: string; input_hash: string; result: unknown },
  expectedHash: string,
): ToolOutcome {
  if (existing.input_hash.trim() !== expectedHash) {
    return {
      result: toolError('INVALID_INPUT', 'Idempotency key was reused with different input.'),
      auditDecision: null,
    };
  }
  return existing.state === 'succeeded'
    ? { result: existing.result, auditDecision: 'pass' }
    : {
        result: toolError('SEND_TIMEOUT', 'The prior tool execution is still unresolved.'),
        auditDecision: null,
      };
}

async function saveStartedExecution(
  runId: string,
  key: string,
  toolName: string,
  hash: string,
): Promise<void> {
  await sql`
    insert into agent_tool_executions(agent_run_id, idempotency_key, tool_name, input_hash, state)
    values (${runId}, ${key}, ${toolName}, ${hash}, 'started')
    on conflict (agent_run_id, idempotency_key) do nothing
  `.execute(db);
}

async function saveToolExecution(
  runId: string,
  key: string,
  toolName: string,
  hash: string,
  result: unknown,
): Promise<void> {
  await sql`
    insert into agent_tool_executions(agent_run_id, idempotency_key, tool_name, input_hash, state, result)
    values (${runId}, ${key}, ${toolName}, ${hash}, 'succeeded', ${JSON.stringify(result)}::jsonb)
    on conflict (agent_run_id, idempotency_key) do update set
      state = 'succeeded', result = excluded.result, updated_at = now()
    where agent_tool_executions.input_hash = excluded.input_hash
  `.execute(db);
}

async function persistToolTurn(
  run: AgentRun,
  workerId: string,
  turnNo: number,
  tool: ToolUse,
  outcome: ToolOutcome,
  rawResponse: string,
  elapsedMs: number,
): Promise<void> {
  const { result: boundedResult, truncated } = boundToolResult(outcome.result);
  const resultErrorCode =
    typeof boundedResult === 'object' && boundedResult !== null && 'code' in boundedResult
      ? String((boundedResult as { code: unknown }).code)
      : null;
  await db.transaction().execute(async (trx) => {
    const transcript = await sql<{ transcript: unknown[] }>`
      select transcript from agent_transcripts where agent_run_id = ${run.id} for update
    `.execute(trx);
    const messages = transcript.rows[0]?.transcript ?? [];
    messages.push({ role: 'assistant', content: [{ type: 'tool_use', ...tool }] });
    messages.push({
      role: 'user',
      content: [
        {
          type: 'tool_result',
          tool_use_id: tool.id,
          content: JSON.stringify(boundedResult),
          ...(resultErrorCode ? { is_error: true } : {}),
        },
      ],
    });
    await sql`
      update agent_transcripts set transcript = ${JSON.stringify(messages)}::jsonb, updated_at = now()
      where agent_run_id = ${run.id}
    `.execute(trx);
    await sql`
      update agent_turn_attempts set state = 'completed', completed_at = now()
      where agent_run_id = ${run.id} and turn_no = ${turnNo}
    `.execute(trx);
    await trx
      .insertInto('agent_steps')
      .values({
        agent_run_id: run.id,
        turn_no: turnNo,
        step_type: 'tool',
        tool_use_id: tool.id,
        tool_name: tool.name,
        input: tool.input,
        result: boundedResult,
        audit_decision: outcome.auditDecision,
        error_code: resultErrorCode,
        raw_response: rawResponse.slice(0, 2_000),
        truncated,
      })
      .execute();
    await sql`
      update agent_runs set step_count = ${turnNo}, protocol_error_count = 0,
        active_ms = active_ms + ${Math.max(0, elapsedMs)}
      where id = ${run.id} and lease_owner = ${workerId} and status = 'running'
    `.execute(trx);
    await appendAgentRunEvent(trx, run, 'running', null);
  });
}

function boundToolResult(value: unknown): { result: unknown; truncated: boolean } {
  const fits = (candidate: unknown) =>
    Buffer.byteLength(JSON.stringify(candidate), 'utf8') <= maxToolResultBytes;
  if (fits(value)) return { result: value, truncated: false };

  if (
    typeof value === 'object' &&
    value !== null &&
    'messages' in value &&
    Array.isArray((value as { messages: unknown }).messages)
  ) {
    const source = value as { messages: unknown[]; [key: string]: unknown };
    const messages = [...source.messages];
    while (messages.length > 0) {
      const candidate = { ...source, messages, truncated: true };
      if (fits(candidate)) return { result: candidate, truncated: true };
      messages.shift();
    }
  }

  const raw = JSON.stringify(value);
  let preview = raw.slice(0, 1_000);
  let result: unknown = { truncated: true, preview };
  while (!fits(result) && preview.length > 0) {
    preview = preview.slice(0, Math.floor(preview.length / 2));
    result = { truncated: true, preview };
  }
  return { result, truncated: true };
}

async function persistTextTurn(
  run: AgentRun,
  workerId: string,
  turnNo: number,
  summary: string,
  rawResponse: string,
  elapsedMs: number,
): Promise<void> {
  await db.transaction().execute(async (trx) => {
    await trx
      .insertInto('agent_steps')
      .values({
        agent_run_id: run.id,
        turn_no: turnNo,
        step_type: 'text',
        result: { summary: summary.slice(0, 200) },
        raw_response: rawResponse.slice(0, 2_000),
      })
      .execute();
    await sql`
      update agent_runs set step_count = ${turnNo}, protocol_error_count = 0,
        active_ms = active_ms + ${Math.max(0, elapsedMs)}, summary = ${summary.slice(0, 1_000)},
        status = 'succeeded', finish_reason = 'end_turn', finished_at = now(),
        lease_owner = null, lease_until = null
      where id = ${run.id} and lease_owner = ${workerId} and status = 'running'
    `.execute(trx);
    await appendAgentRunEvent(trx, run, 'finished', 'final');
    await startPendingRun(trx, run);
  });
}

async function recordProtocolError(
  run: AgentRun,
  workerId: string,
  turnNo: number,
  code: string,
  message: string,
  rawResponse = '',
  elapsedMs = 0,
): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const nextErrorCount = run.protocol_error_count + 1;
    const nextStepCount = turnNo;
    const activeMs = run.active_ms + Math.max(0, elapsedMs);
    const finished = nextErrorCount >= 3 || nextStepCount >= maxTurns || activeMs >= activeBudgetMs;
    const finishReason =
      nextErrorCount >= 3
        ? 'protocol_errors'
        : nextStepCount >= maxTurns || activeMs >= activeBudgetMs
          ? 'budget_exhausted'
          : null;
    const transcript = await sql<{ transcript: unknown[] }>`
      select transcript from agent_transcripts where agent_run_id = ${run.id} for update
    `.execute(trx);
    const messages = transcript.rows[0]?.transcript ?? [];
    messages.push({
      role: 'user',
      content: [{ type: 'text', text: `PROTOCOL_ERROR ${code}: ${message}` }],
    });
    await sql`
      update agent_transcripts set transcript = ${JSON.stringify(messages)}::jsonb, updated_at = now()
      where agent_run_id = ${run.id}
    `.execute(trx);
    await trx
      .insertInto('agent_steps')
      .values({
        agent_run_id: run.id,
        turn_no: turnNo,
        step_type: 'error',
        error_code: code,
        result: { message: message.slice(0, 200) },
        raw_response: rawResponse.slice(0, 2_000),
      })
      .execute();
    await sql`
      update agent_turn_attempts set state = 'failed', completed_at = now()
      where agent_run_id = ${run.id} and turn_no = ${turnNo}
    `.execute(trx);
    await sql`
      update agent_runs set step_count = ${turnNo}, protocol_error_count = ${nextErrorCount},
        active_ms = ${activeMs},
        status = ${finished ? 'failed' : 'running'},
        finish_reason = ${finishReason}, finished_at = case when ${finished} then now() else null end,
        lease_owner = null, lease_until = null
      where id = ${run.id} and lease_owner = ${workerId} and status = 'running'
    `.execute(trx);
    await appendAgentRunEvent(trx, run, finished ? 'failed' : 'running', finishReason);
    if (finished) await startPendingRun(trx, run);
  });
}

async function finishRun(
  run: AgentRun,
  workerId: string,
  status: 'succeeded' | 'failed' | 'blocked' | 'cancelled',
  finishReason: string,
  summary: string | null,
): Promise<void> {
  await db.transaction().execute(async (trx) => {
    await sql`
      update agent_runs set status = ${status}, finish_reason = ${finishReason},
        summary = ${summary}, finished_at = now(), lease_owner = null, lease_until = null
      where id = ${run.id} and lease_owner = ${workerId} and status = 'running'
    `.execute(trx);
    await appendAgentRunEvent(trx, run, status, finishReason);
    await startPendingRun(trx, run);
  });
}

async function appendAgentRunEvent(
  trx: DbTransaction,
  run: AgentRun,
  status: string,
  finishReason: string | null,
): Promise<void> {
  await appendWsEvent(trx, 'agent_run', {
    runId: run.id,
    groupId: run.group_id,
    status: status === 'succeeded' ? 'finished' : status,
    endReason: mapAgentEndReason(finishReason),
  });
}

function mapAgentEndReason(reason: string | null): string | null {
  if (!reason) return null;
  if (['agent_finish', 'end_turn', 'final'].includes(reason)) return 'final';
  if (['step_limit', 'active_budget_exceeded', 'budget_exhausted'].includes(reason)) {
    return 'budget_exhausted';
  }
  if (['protocol_errors', 'BAD_JSON', 'INVALID_RESPONSE', 'TURN_TIMEOUT'].includes(reason)) {
    return 'protocol_errors';
  }
  if (['audit_unavailable', 'audit_blocked'].includes(reason)) return 'audit_blocked';
  if (['group_unavailable', 'cancelled'].includes(reason)) return 'cancelled';
  return reason;
}

async function startPendingRun(trx: DbTransaction, run: AgentRun): Promise<void> {
  const group = await sql<{ agent_enabled: boolean; status: string }>`
    select agent_enabled, status from groups where id = ${run.group_id} for update
  `.execute(trx);
  if (!group.rows[0]?.agent_enabled || group.rows[0].status !== 'active') return;
  const pending = await sql<{ message_id: string }>`
    select message_id from pending_agent_triggers where agent_run_id = ${run.id}
    order by created_at asc, message_id asc for update
  `.execute(trx);
  if (pending.rows.length === 0) return;
  await createAgentRun(
    trx,
    run.group_id,
    pending.rows.map((row) => row.message_id),
  );
  await sql`delete from pending_agent_triggers where agent_run_id = ${run.id}`.execute(trx);
}

function hashInput(toolName: string, input: unknown): string {
  return createHash('sha256')
    .update(`${toolName}:${JSON.stringify(input)}`)
    .digest('hex');
}
