import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import type { FastifyInstance } from 'fastify';
import { createClaudeAgentApp, type ClaudeAgentConfig } from './app.js';

const apps: FastifyInstance[] = [];

const baseConfig: ClaudeAgentConfig = {
  port: 0,
  apiKey: 'test-api-key',
  dataExportConsent: true,
  baseUrl: 'https://api.anthropic.com',
  apiVersion: '2026-10-21',
  turnModel: 'test-turn-model',
  auditModel: 'test-audit-model',
  maxTokens: 768,
};

const tools = [
  {
    name: 'get_recent_messages',
    description: 'Read messages.',
    input_schema: {
      type: 'object',
      properties: { limit: { type: 'integer', minimum: 1, maximum: 50 } },
      required: ['limit'],
      additionalProperties: false,
    },
  },
  {
    name: 'send_message',
    description: 'Send a message.',
    input_schema: {
      type: 'object',
      properties: {
        text: { type: 'string', minLength: 1, maxLength: 2_000 },
        idempotency_key: { type: 'string', minLength: 1, maxLength: 128 },
      },
      required: ['text', 'idempotency_key'],
      additionalProperties: false,
    },
  },
  {
    name: 'kick_user',
    description: 'Remove a member.',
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
    description: 'Finish a run.',
    input_schema: {
      type: 'object',
      properties: { summary: { type: 'string', maxLength: 1_000 } },
      required: ['summary'],
      additionalProperties: false,
    },
  },
];

const turnRequest = {
  runId: 'run-test',
  tools,
  messages: [{ role: 'user', content: [{ type: 'text', text: '{"groupId":"group-test"}' }] }],
};

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

test('turn adapts a Claude tool call to the exact one-block service contract', async () => {
  let sentBody: Record<string, unknown> | undefined;
  const app = createClaudeAgentApp(baseConfig, async (_input, init) => {
    sentBody = JSON.parse(String(init?.body)) as Record<string, unknown>;
    return jsonResponse({
      content: [
        { type: 'text', text: 'I will inspect the recent messages.' },
        { type: 'tool_use', id: 'toolu_test', name: 'get_recent_messages', input: { limit: 10 } },
      ],
      stop_reason: 'tool_use',
    });
  });
  apps.push(app);

  const response = await app.inject({ method: 'POST', url: '/agent/turn', payload: turnRequest });

  assert.equal(response.statusCode, 200);
  assert.deepEqual(response.json(), {
    stop_reason: 'tool_use',
    content: [
      { type: 'tool_use', id: 'toolu_test', name: 'get_recent_messages', input: { limit: 10 } },
    ],
  });
  assert.equal(sentBody?.model, 'test-turn-model');
  assert.equal(Array.isArray(sentBody?.tools), true);
});

test('turn maps Claude end_turn text to one text block', async () => {
  const app = createClaudeAgentApp(baseConfig, async () =>
    jsonResponse({
      content: [
        { type: 'text', text: 'Task complete.' },
        { type: 'text', text: 'No further action is needed.' },
      ],
      stop_reason: 'end_turn',
    }),
  );
  apps.push(app);

  const response = await app.inject({ method: 'POST', url: '/agent/turn', payload: turnRequest });

  assert.equal(response.statusCode, 200);
  assert.deepEqual(response.json(), {
    stop_reason: 'end_turn',
    content: [{ type: 'text', text: 'Task complete.\nNo further action is needed.' }],
  });
});

test('turn rejects anything but the four required tools before contacting Claude', async () => {
  let called = false;
  const app = createClaudeAgentApp(baseConfig, async () => {
    called = true;
    return jsonResponse({});
  });
  apps.push(app);

  const response = await app.inject({
    method: 'POST',
    url: '/agent/turn',
    payload: { ...turnRequest, tools: tools.slice(0, 3) },
  });

  assert.equal(response.statusCode, 400);
  assert.equal(called, false);
});

test('turn rejects schemas whose required fields do not match their properties', async () => {
  let called = false;
  const app = createClaudeAgentApp(baseConfig, async () => {
    called = true;
    return jsonResponse({});
  });
  apps.push(app);

  const invalidTools = tools.map((tool, index) =>
    index === 0
      ? {
          ...tool,
          input_schema: {
            ...tool.input_schema,
            required: ['unexpected'],
          },
        }
      : tool,
  );
  const response = await app.inject({
    method: 'POST',
    url: '/agent/turn',
    payload: { ...turnRequest, tools: invalidTools },
  });

  assert.equal(response.statusCode, 400);
  assert.equal(called, false);
});

test('audit maps the constrained Claude verdict tool to the audit service contract', async () => {
  const app = createClaudeAgentApp(baseConfig, async (_input, init) => {
    const body = JSON.parse(String(init?.body)) as { tools?: Array<{ name: string }> };
    assert.equal(body.tools?.[0]?.name, 'record_audit_verdict');
    return jsonResponse({
      content: [
        {
          type: 'tool_use',
          id: 'toolu_audit',
          name: 'record_audit_verdict',
          input: { verdict: 'fail', reason: 'Contains targeted harassment.' },
        },
      ],
      stop_reason: 'tool_use',
    });
  });
  apps.push(app);

  const response = await app.inject({
    method: 'POST',
    url: '/agent/audit',
    payload: { text: 'unsafe message', groupId: 'group-test' },
  });

  assert.equal(response.statusCode, 200);
  assert.deepEqual(response.json(), { verdict: 'fail', reason: 'Contains targeted harassment.' });
});

test('third-party requests are blocked until data export is explicitly enabled', async () => {
  let called = false;
  const app = createClaudeAgentApp({ ...baseConfig, dataExportConsent: false }, async () => {
    called = true;
    return jsonResponse({});
  });
  apps.push(app);

  const response = await app.inject({ method: 'POST', url: '/agent/turn', payload: turnRequest });

  assert.equal(response.statusCode, 403);
  assert.equal(response.json().error.code, 'DATA_EXPORT_NOT_AUTHORIZED');
  assert.equal(called, false);
});

function jsonResponse(value: unknown): Response {
  return new Response(JSON.stringify(value), {
    status: 200,
    headers: { 'content-type': 'application/json' },
  });
}
