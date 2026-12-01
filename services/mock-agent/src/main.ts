import Fastify from 'fastify';
import { createHash } from 'node:crypto';
import { closeDatabase, getDatabase } from '@platform/database';
import { sql } from 'kysely';
import { z } from 'zod';

const port = Number.parseInt(process.env.MOCK_AGENT_PORT ?? '4002', 10);
const db = getDatabase();
const app = Fastify({ logger: true });
const MockScenarioSchema = z
  .object({
    turnSequence: z
      .array(
        z.enum([
          'normal',
          'bad_json',
          'unknown_tool',
          'end_turn',
          'retry_same_send',
          'duplicate_tool_use_id',
          'repeat_recent_messages',
          'slow_response',
        ]),
      )
      .max(12)
      .default([]),
    auditVerdict: z.enum(['env', 'pass', 'fail', 'unknown']).default('env'),
    turnDelayMs: z.number().int().min(1).max(30_000).default(15_000),
    auditFailure: z
      .enum(['none', 'http_500', 'bad_json', 'missing_verdict', 'slow_response'])
      .default('none'),
    auditDelayMs: z.number().int().min(1).max(15_000).default(6_000),
  })
  .strict();
type MockScenario = z.infer<typeof MockScenarioSchema>;
let mockScenario: MockScenario = MockScenarioSchema.parse({});
const runTurnIndexes = new Map<string, number>();

app.get('/health', async () => {
  await sql`select 1`.execute(db);
  return { ok: true, service: 'mock-agent' };
});

app.put<{ Body: unknown }>('/__dev/scenario', async (request) => {
  mockScenario = MockScenarioSchema.parse(request.body);
  runTurnIndexes.clear();
  return { scenario: mockScenario };
});

app.post<{
  Body: {
    runId: string;
    tools?: Array<{ name: string; input_schema?: { type?: string; required?: string[] } }>;
    messages?: unknown[];
  };
}>('/agent/turn', async (request, reply) => {
  const { runId, tools, messages } = request.body;
  const requiredByTool: Record<string, string[]> = {
    get_recent_messages: ['limit'],
    send_message: ['text', 'idempotency_key'],
    kick_user: ['platform_user_id', 'reason'],
    finish: ['summary'],
  };
  const toolsValid =
    tools?.length === 4 &&
    tools.every((tool) => {
      const required = requiredByTool[tool.name];
      return Boolean(
        required &&
        tool.input_schema?.type === 'object' &&
        required.every((field) => tool.input_schema?.required?.includes(field)),
      );
    }) &&
    new Set(tools.map((tool) => tool.name)).size === 4;

  if (!runId || !Array.isArray(messages) || !toolsValid) {
    return reply
      .code(400)
      .send({ error: { code: 'TOOLS_INVALID', message: 'Invalid tool definitions.' } });
  }

  await sql`
    insert into mock_agent.sessions(run_id, transcript)
    values (${runId}, ${JSON.stringify(messages)}::jsonb)
    on conflict (run_id) do update
      set transcript = excluded.transcript, updated_at = now()
  `.execute(db);

  const callIndex = runTurnIndexes.get(runId) ?? 0;
  runTurnIndexes.set(runId, callIndex + 1);
  const mode = mockScenario.turnSequence[callIndex] ?? 'normal';
  if (mode === 'slow_response') await delay(mockScenario.turnDelayMs);
  if (mode === 'bad_json') {
    return reply.type('application/json').send('{ invalid mock response');
  }
  if (mode === 'unknown_tool') {
    return {
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `${runId}:unknown:${callIndex}`,
          name: 'unknown_tool',
          input: {},
        },
      ],
    };
  }
  if (mode === 'end_turn') {
    return {
      stop_reason: 'end_turn',
      content: [{ type: 'text', text: 'Mock Agent scenario completed.' }],
    };
  }
  if (mode === 'retry_same_send') {
    const previous = previousSendToolInput(messages);
    if (previous) {
      return {
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: `${runId}:retry:${callIndex}`,
            name: 'send_message',
            input: previous,
          },
        ],
      };
    }
  }
  if (mode === 'duplicate_tool_use_id') {
    const priorId = latestToolUseId(messages);
    if (priorId) {
      return {
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: priorId,
            name: 'get_recent_messages',
            input: { limit: 10 },
          },
        ],
      };
    }
  }
  if (mode === 'repeat_recent_messages') {
    return {
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `${runId}:repeat:${callIndex}`,
          name: 'get_recent_messages',
          input: { limit: 10 },
        },
      ],
    };
  }

  const turnIndex = countToolUses(messages);
  if (turnIndex === 0) {
    return {
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `${runId}:recent`,
          name: 'get_recent_messages',
          input: { limit: 10 },
        },
      ],
    };
  }
  if (turnIndex === 1) {
    const recentMessage = latestInboundMessage(messages) ?? '你的消息';
    return {
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `${runId}:reply`,
          name: 'send_message',
          input: {
            text: `收到，我已经看到你的消息：${recentMessage}`.slice(0, 500),
            idempotency_key: `${runId}:reply`,
          },
        },
      ],
    };
  }
  return {
    stop_reason: 'tool_use',
    content: [
      {
        type: 'tool_use',
        id: `${runId}:finish`,
        name: 'finish',
        input: { summary: '已读取群消息并完成回复。' },
      },
    ],
  };
});

app.post<{
  Body: { text: string; groupId: string };
}>('/agent/audit', async (request, reply) => {
  const { text, groupId } = request.body;
  if (typeof text !== 'string' || typeof groupId !== 'string') {
    return reply.code(400).send({ error: { code: 'INVALID_AUDIT_REQUEST' } });
  }

  if (mockScenario.auditFailure === 'http_500') {
    return reply.code(500).send({ error: { code: 'AUDIT_INJECTED_FAILURE' } });
  }
  if (mockScenario.auditFailure === 'bad_json') {
    return reply.type('application/json').send('{ invalid audit response');
  }
  if (mockScenario.auditFailure === 'missing_verdict') return { reason: 'verdict omitted' };
  if (mockScenario.auditFailure === 'slow_response') await delay(mockScenario.auditDelayMs);

  const runId = groupId;
  const toolUseId = createHash('sha256').update(`${groupId}:${text}`).digest('hex');
  const toolName = text.startsWith('{"action":"kick"') ? 'kick_user' : 'send_message';
  const input = { text, groupId };

  const prior = await sql<{ decision: string }>`
    select decision from mock_agent.audit_records
    where run_id = ${runId} and tool_use_id = ${toolUseId}
  `.execute(db);
  if (prior.rows[0])
    return { verdict: prior.rows[0].decision, reason: 'Existing idempotent decision.' };

  const configured =
    mockScenario.auditVerdict === 'env'
      ? process.env.MOCK_AGENT_AUDIT_VERDICT
      : mockScenario.auditVerdict;
  const verdict = configured === 'fail' || configured === 'unknown' ? configured : 'pass';
  await sql`
    insert into mock_agent.audit_records(run_id, tool_use_id, tool_name, input, decision)
    values (${runId}, ${toolUseId}, ${toolName}, ${JSON.stringify({ ...input, groupId })}::jsonb, ${verdict})
    on conflict (run_id, tool_use_id) do nothing
  `.execute(db);
  const saved = await sql<{ decision: string }>`
    select decision from mock_agent.audit_records
    where run_id = ${runId} and tool_use_id = ${toolUseId}
  `.execute(db);
  return { verdict: saved.rows[0]?.decision ?? verdict, reason: 'Mock audit decision.' };
});

function countToolUses(messages: unknown[]): number {
  let count = 0;
  for (const message of messages) {
    if (!isObject(message) || message.role !== 'assistant' || !Array.isArray(message.content))
      continue;
    count += message.content.filter((block) => isObject(block) && block.type === 'tool_use').length;
  }
  return count;
}

function latestToolUseId(messages: unknown[]): string | null {
  for (const message of [...messages].reverse()) {
    if (!isObject(message) || message.role !== 'assistant' || !Array.isArray(message.content))
      continue;
    const tool = [...message.content]
      .reverse()
      .find((block) => isObject(block) && block.type === 'tool_use');
    if (isObject(tool) && typeof tool.id === 'string') return tool.id;
  }
  return null;
}

function delay(durationMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, durationMs));
}

function previousSendToolInput(messages: unknown[]): Record<string, unknown> | null {
  for (const message of [...messages].reverse()) {
    if (!isObject(message) || message.role !== 'assistant' || !Array.isArray(message.content))
      continue;
    const tool = [...message.content]
      .reverse()
      .find(
        (block) => isObject(block) && block.type === 'tool_use' && block.name === 'send_message',
      );
    if (isObject(tool) && isObject(tool.input)) return tool.input;
  }
  return null;
}

function latestInboundMessage(messages: unknown[]): string | null {
  for (const message of [...messages].reverse()) {
    if (!isObject(message) || message.role !== 'user' || !Array.isArray(message.content)) continue;
    for (const block of [...message.content].reverse()) {
      if (!isObject(block) || block.type !== 'tool_result' || typeof block.content !== 'string')
        continue;
      try {
        const result: unknown = JSON.parse(block.content);
        const resultMessages =
          isObject(result) && Array.isArray(result.messages) ? result.messages : result;
        if (!Array.isArray(resultMessages)) continue;
        for (const item of [...resultMessages].reverse()) {
          if (isObject(item) && item.isOwn === false && typeof item.text === 'string') {
            return item.text.slice(0, 300);
          }
        }
      } catch {
        return null;
      }
    }
  }
  return null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

try {
  await app.listen({ host: '0.0.0.0', port });
} catch (error) {
  app.log.error(error);
  process.exitCode = 1;
  await closeDatabase();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void app.close().finally(closeDatabase));
}
