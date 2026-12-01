import Fastify from 'fastify';
import { randomUUID } from 'node:crypto';
import { closeDatabase, getDatabase } from '@platform/database';
import { sql } from 'kysely';
import { z } from 'zod';

const port = Number.parseInt(process.env.MOCK_GATEWAY_PORT ?? '4001', 10);
const db = getDatabase();
const app = Fastify({ logger: true });
const AccountScenarioSchema = z
  .object({
    rateLimitOnceSeconds: z.number().int().min(1).max(60).optional(),
    timeoutAfterAcceptMs: z.number().int().min(100).max(4_000).optional(),
  })
  .strict();
const GroupScenarioSchema = z.object({ writeForbidden: z.boolean().optional() }).strict();

app.get('/health', async () => {
  await sql`select 1`.execute(db);
  return { ok: true, service: 'mock-gateway' };
});

app.get<{ Params: { id: string } }>('/media/:id', async (request, reply) => {
  if (request.params.id !== 'demo') {
    return reply.code(404).send({ error: { code: 'MEDIA_NOT_FOUND' } });
  }
  const pixel = Buffer.from(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/pZ8AAAAASUVORK5CYII=',
    'base64',
  );
  return reply.type('image/png').header('cache-control', 'public, max-age=60').send(pixel);
});

app.put<{ Params: { accountId: string } }>(
  '/__dev/scenarios/accounts/:accountId',
  async (request, reply) => {
    const scenario = AccountScenarioSchema.parse(request.body);
    const updated = await sql`
      update mock_gateway.accounts set scenario = ${JSON.stringify(scenario)}::jsonb,
        updated_at = now()
      where account_key = ${request.params.accountId}
      returning account_key
    `.execute(db);
    if (!updated.rows[0]) return reply.code(404).send({ error: { code: 'ACCOUNT_NOT_FOUND' } });
    return { scenario };
  },
);

app.put<{ Params: { groupId: string } }>('/__dev/scenarios/groups/:groupId', async (request) => {
  const scenario = GroupScenarioSchema.parse(request.body);
  await sql`
      insert into mock_gateway.scenarios(scenario_key, scenario, updated_at)
      values (${`group:${request.params.groupId}`}, ${JSON.stringify(scenario)}::jsonb, now())
      on conflict (scenario_key) do update
        set scenario = excluded.scenario, updated_at = excluded.updated_at
    `.execute(db);
  return { scenario };
});

app.post<{
  Params: { groupId: string };
  Body: {
    senderPlatformUserId: string;
    text: string;
    duplicateCount?: number;
    mediaUrl?: string;
  };
}>('/__dev/groups/:groupId/inbound', async (request, reply) => {
  const body = z
    .object({
      senderPlatformUserId: z.string().min(1),
      text: z.string().min(1).max(10_000),
      duplicateCount: z.number().int().min(1).max(3).default(1),
      mediaUrl: z.string().url().optional(),
    })
    .parse(request.body);
  const group = await sql<{ group_id: string }>`
    select group_id from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  if (!group.rows[0]) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });

  const msgId = `in_${randomUUID()}`;
  const sentAt = new Date().toISOString();
  const payload = {
    groupId: request.params.groupId,
    msgId,
    senderPlatformUserId: body.senderPlatformUserId,
    text: body.text,
    sentAt,
    ...(body.mediaUrl ? { mediaUrl: body.mediaUrl } : {}),
  };
  const eventIds: string[] = [];
  for (let index = 0; index < body.duplicateCount; index += 1) {
    const event = await sql<{ event_id: string }>`
      insert into mock_gateway.events(event_type, payload)
      values ('message', ${JSON.stringify(payload)}::jsonb)
      returning event_id::text
    `.execute(db);
    eventIds.push(event.rows[0]!.event_id);
  }
  return reply.code(202).send({ msgId, eventIds });
});

app.post<{ Params: { accountId: string } }>('/accounts/:accountId/connect', async (request) => {
  const platformUserId = `platform_${request.params.accountId.replaceAll('-', '').slice(0, 20)}`;
  await sql`
    insert into mock_gateway.accounts(account_key, platform_user_id, online)
    values (${request.params.accountId}, ${platformUserId}, true)
    on conflict (account_key) do update set online = true, updated_at = now()
  `.execute(db);
  return { platformUserId };
});

app.post<{ Body: { creatorAccountId: string } }>('/groups', async (request, reply) => {
  const body = z.object({ creatorAccountId: z.string().uuid() }).parse(request.body);
  const creator = await sql<{ platform_user_id: string }>`
    select platform_user_id from mock_gateway.accounts
    where account_key = ${body.creatorAccountId} and online = true
  `.execute(db);
  const platformUserId = creator.rows[0]?.platform_user_id;
  if (!platformUserId) {
    return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });
  }

  const groupId = `grp_${randomUUID()}`;
  const members = [{ accountId: body.creatorAccountId, platformUserId, role: 'creator' }];
  await sql`
    insert into mock_gateway.groups(group_id, name, creator_id, members)
    values (${groupId}, ${`Group ${groupId.slice(-8)}`}, ${platformUserId}, ${JSON.stringify(members)}::jsonb)
  `.execute(db);
  return reply.code(201).send({ groupId });
});

app.post<{ Params: { groupId: string } }>('/groups/:groupId/invite', async (request, reply) => {
  const group = await sql<{ group_id: string }>`
    select group_id from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  if (!group.rows[0]) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });

  const inviteLink = `invite_${randomUUID()}`;
  await sql`
    insert into mock_gateway.invites(group_id, invite_link, ready_at, expires_at)
    values (${request.params.groupId}, ${inviteLink}, now(), now() + interval '1 hour')
    on conflict (group_id) do update set
      invite_link = excluded.invite_link,
      ready_at = excluded.ready_at,
      expires_at = excluded.expires_at
  `.execute(db);
  return { inviteLink, readyAfterMs: 0 };
});

app.post<{
  Params: { groupId: string };
  Body: { accountId: string; inviteLink: string };
}>('/groups/:groupId/join', async (request, reply) => {
  const body = z
    .object({ accountId: z.string().uuid(), inviteLink: z.string().min(1) })
    .parse(request.body);
  const account = await sql<{ platform_user_id: string }>`
    select platform_user_id from mock_gateway.accounts
    where account_key = ${body.accountId} and online = true
  `.execute(db);
  const platformUserId = account.rows[0]?.platform_user_id;
  if (!platformUserId) return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });

  const invite = await sql<{ ready_at: Date; expires_at: Date }>`
    select ready_at, expires_at from mock_gateway.invites
    where group_id = ${request.params.groupId} and invite_link = ${body.inviteLink}
  `.execute(db);
  const inviteRow = invite.rows[0];
  if (!inviteRow || inviteRow.expires_at <= new Date()) {
    return reply.code(410).send({ error: { code: 'INVITE_EXPIRED' } });
  }
  if (inviteRow.ready_at > new Date()) {
    return reply.code(409).send({ error: { code: 'INVITE_NOT_READY' } });
  }

  const group = await sql<{ members: Array<{ platformUserId: string }> }>`
    select members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const members = group.rows[0]?.members;
  if (!members) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  if (members.some((member) => member.platformUserId === platformUserId)) {
    return reply.code(409).send({ error: { code: 'ALREADY_MEMBER' } });
  }

  await sql`
    update mock_gateway.groups
    set members = members || ${JSON.stringify([{ accountId: body.accountId, platformUserId, role: 'member' }])}::jsonb
    where group_id = ${request.params.groupId}
  `.execute(db);
  await sql`
    insert into mock_gateway.events(event_type, payload)
    values ('member_joined', ${JSON.stringify({ groupId: request.params.groupId, platformUserId })}::jsonb)
  `.execute(db);
  return reply.code(202).send({ accepted: true });
});

app.post<{
  Params: { groupId: string };
  Body: { byAccountId: string; accountId: string };
}>('/groups/:groupId/promote', async (request, reply) => {
  const body = z
    .object({ byAccountId: z.string().uuid(), accountId: z.string().uuid() })
    .parse(request.body);
  const actors = await sql<{ account_key: string; platform_user_id: string; online: boolean }>`
    select account_key, platform_user_id, online from mock_gateway.accounts
    where account_key in (${body.byAccountId}, ${body.accountId})
  `.execute(db);
  const by = actors.rows.find((account) => account.account_key === body.byAccountId);
  const target = actors.rows.find((account) => account.account_key === body.accountId);
  if (!by?.online || !target?.online) {
    return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });
  }

  const group = await sql<{ creator_id: string; members: Array<{ platformUserId: string }> }>`
    select creator_id, members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const row = group.rows[0];
  if (!row) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  if (row.creator_id !== by.platform_user_id) {
    return reply.code(403).send({ error: { code: 'NO_PERMISSION' } });
  }
  if (!row.members.some((member) => member.platformUserId === target.platform_user_id)) {
    return reply.code(409).send({ error: { code: 'NOT_MEMBER_YET' } });
  }

  await sql`
    update mock_gateway.groups
    set members = (
      select jsonb_agg(
        case when member->>'platformUserId' = ${target.platform_user_id}
          then jsonb_set(member, '{role}', to_jsonb('admin'::text))
          else member end
      )
      from jsonb_array_elements(members) as member
    )
    where group_id = ${request.params.groupId}
  `.execute(db);
  return {};
});

app.get<{ Params: { groupId: string } }>('/groups/:groupId/members', async (request, reply) => {
  const result = await sql<{ members: Array<{ platformUserId: string }> }>`
    select members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const members = result.rows[0]?.members;
  if (!members) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  return members.map(({ platformUserId }) => ({ platformUserId }));
});

app.post<{ Params: { groupId: string } }>('/groups/:groupId/leave', async (request, reply) => {
  const body = z.object({ accountId: z.string().uuid() }).parse(request.body);
  const account = await sql<{ platform_user_id: string; online: boolean }>`
    select platform_user_id, online from mock_gateway.accounts where account_key = ${body.accountId}
  `.execute(db);
  const actor = account.rows[0];
  if (!actor?.online) return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });

  const group = await sql<{ members: Array<{ platformUserId: string }> }>`
    select members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const members = group.rows[0]?.members;
  if (!members) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  if (!members.some((member) => member.platformUserId === actor.platform_user_id)) {
    return { left: true, alreadyAbsent: true };
  }

  await sql`
    update mock_gateway.groups
    set members = coalesce((
      select jsonb_agg(member) from jsonb_array_elements(members) as member
      where member->>'platformUserId' <> ${actor.platform_user_id}
    ), '[]'::jsonb)
    where group_id = ${request.params.groupId}
  `.execute(db);
  await sql`
    insert into mock_gateway.events(event_type, payload)
    values ('member_left', ${JSON.stringify({
      groupId: request.params.groupId,
      platformUserId: actor.platform_user_id,
      reason: 'leave',
    })}::jsonb)
  `.execute(db);
  return { left: true, platformUserId: actor.platform_user_id };
});

app.post<{
  Params: { groupId: string };
  Body: { byAccountId: string; platformUserId: string; reason: string };
}>('/groups/:groupId/kick', async (request, reply) => {
  const body = z
    .object({
      byAccountId: z.string().uuid(),
      platformUserId: z.string().min(1),
      reason: z.string().trim().min(1).max(500),
    })
    .parse(request.body);
  const actor = await sql<{ platform_user_id: string; online: boolean }>`
    select platform_user_id, online from mock_gateway.accounts where account_key = ${body.byAccountId}
  `.execute(db);
  const actorRow = actor.rows[0];
  if (!actorRow?.online) return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });

  const group = await sql<{
    creator_id: string;
    members: Array<{ platformUserId: string; role: string }>;
  }>`
    select creator_id, members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const groupRow = group.rows[0];
  if (!groupRow) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  const actorMember = groupRow.members.find(
    (member) => member.platformUserId === actorRow.platform_user_id,
  );
  if (
    groupRow.creator_id !== actorRow.platform_user_id &&
    actorMember?.role !== 'admin' &&
    actorMember?.role !== 'creator'
  ) {
    return reply.code(403).send({ error: { code: 'NO_PERMISSION' } });
  }
  if (!groupRow.members.some((member) => member.platformUserId === body.platformUserId)) {
    return { removed: true, alreadyAbsent: true };
  }

  await sql`
    update mock_gateway.groups
    set members = coalesce((
      select jsonb_agg(member) from jsonb_array_elements(members) as member
      where member->>'platformUserId' <> ${body.platformUserId}
    ), '[]'::jsonb)
    where group_id = ${request.params.groupId}
  `.execute(db);
  await sql`
    insert into mock_gateway.events(event_type, payload)
    values ('member_left', ${JSON.stringify({
      groupId: request.params.groupId,
      platformUserId: body.platformUserId,
      reason: body.reason,
    })}::jsonb)
  `.execute(db);
  return { removed: true, platformUserId: body.platformUserId };
});

app.post<{
  Params: { groupId: string };
  Body: { accountId: string; clientMsgId: string; text: string };
}>('/groups/:groupId/send', async (request, reply) => {
  const body = z
    .object({
      accountId: z.string().uuid(),
      clientMsgId: z.string().min(1),
      text: z.string().min(1),
    })
    .parse(request.body);
  const account = await sql<{
    platform_user_id: string;
    online: boolean;
    scenario: Record<string, unknown>;
  }>`
    select platform_user_id, online, scenario from mock_gateway.accounts where account_key = ${body.accountId}
  `.execute(db);
  const sender = account.rows[0];
  if (!sender?.online) return reply.code(409).send({ error: { code: 'ACCOUNT_OFFLINE' } });

  const group = await sql<{ members: Array<{ platformUserId: string }> }>`
    select members from mock_gateway.groups where group_id = ${request.params.groupId}
  `.execute(db);
  const members = group.rows[0]?.members;
  if (!members) return reply.code(404).send({ error: { code: 'GROUP_NOT_FOUND' } });
  if (!members.some((member) => member.platformUserId === sender.platform_user_id)) {
    return reply.code(403).send({ error: { code: 'SENDER_NOT_IN_GROUP' } });
  }

  const groupScenario = await sql<{ scenario: { writeForbidden?: boolean } }>`
    select scenario from mock_gateway.scenarios where scenario_key = ${`group:${request.params.groupId}`}
  `.execute(db);
  if (groupScenario.rows[0]?.scenario.writeForbidden) {
    return reply.code(403).send({ error: { code: 'GROUP_WRITE_FORBIDDEN' } });
  }

  const rateLimit = z.number().int().positive().safeParse(sender.scenario.rateLimitOnceSeconds);
  if (rateLimit.success) {
    await sql`
      update mock_gateway.accounts set scenario = scenario - 'rateLimitOnceSeconds', updated_at = now()
      where account_key = ${body.accountId}
    `.execute(db);
    return reply.code(429).send({
      error: { code: 'RATE_LIMITED', retryAfterSeconds: rateLimit.data },
    });
  }

  const timeout = z
    .number()
    .int()
    .min(100)
    .max(4_000)
    .safeParse(sender.scenario.timeoutAfterAcceptMs);
  if (timeout.success) {
    await sql`
      update mock_gateway.accounts set scenario = scenario - 'timeoutAfterAcceptMs', updated_at = now()
      where account_key = ${body.accountId}
    `.execute(db);
    setTimeout(() => {
      void persistOutgoingMessage(
        request.params.groupId,
        body.accountId,
        sender.platform_user_id,
        body.clientMsgId,
        body.text,
      ).catch((error: unknown) =>
        app.log.error({ error, clientMsgId: body.clientMsgId }, 'Delayed mock send failed'),
      );
    }, timeout.data);
    return reply.code(504).send({ error: { code: 'NETWORK_TIMEOUT' } });
  }

  await persistOutgoingMessage(
    request.params.groupId,
    body.accountId,
    sender.platform_user_id,
    body.clientMsgId,
    body.text,
  );
  return reply.code(202).send({ accepted: true });
});

async function persistOutgoingMessage(
  groupId: string,
  accountId: string,
  senderPlatformUserId: string,
  clientMsgId: string,
  text: string,
): Promise<void> {
  const msgId = `msg_${randomUUID()}`;
  const sentAt = new Date();
  await db.transaction().execute(async (trx) => {
    await sql`
      insert into mock_gateway.messages(msg_id, group_id, client_msg_id, sender_id, text, sent_at)
      values (${msgId}, ${groupId}, ${clientMsgId}, ${senderPlatformUserId}, ${text}, ${sentAt})
    `.execute(trx);
    await sql`
      insert into mock_gateway.events(event_type, payload)
      values ('message', ${JSON.stringify({
        groupId,
        msgId,
        clientMsgId,
        senderPlatformUserId,
        text,
        sentAt: sentAt.toISOString(),
        accountId,
      })}::jsonb)
    `.execute(trx);
    await sql`
      insert into mock_gateway.events(event_type, payload)
      values ('message_sent', ${JSON.stringify({ clientMsgId, msgId, sentAt: sentAt.toISOString() })}::jsonb)
    `.execute(trx);
  });
}

app.get<{
  Params: { groupId: string; clientMsgId: string };
}>('/groups/:groupId/messages/by-client-id/:clientMsgId', async (request, reply) => {
  const result = await sql<{ msg_id: string; sent_at: Date }>`
    select msg_id, sent_at from mock_gateway.messages
    where group_id = ${request.params.groupId} and client_msg_id = ${request.params.clientMsgId}
    order by sent_at asc, msg_id asc limit 1
  `.execute(db);
  const message = result.rows[0];
  if (!message) return reply.code(404).send({ error: { code: 'MESSAGE_NOT_FOUND' } });
  return { msgId: message.msg_id, sentAt: message.sent_at.toISOString() };
});

app.post<{ Params: { accountId: string } }>(
  '/accounts/:accountId/disconnect',
  async (request, reply) => {
    await sql`
    update mock_gateway.accounts set online = false, updated_at = now()
    where account_key = ${request.params.accountId}
  `.execute(db);
    return reply.code(200).send({ ok: true });
  },
);

app.get<{ Querystring: { since?: string } }>('/events', async (request, reply) => {
  const rawSince = request.query.since ?? '0';
  if (!/^(0|[1-9]\d*)$/.test(rawSince)) {
    return reply.code(400).send({ error: 'since must be a non-negative event id' });
  }

  let cursor = rawSince;
  reply.hijack();
  reply.raw.writeHead(200, {
    'content-type': 'text/event-stream',
    'cache-control': 'no-cache, no-transform',
    connection: 'keep-alive',
  });
  let closed = false;
  request.raw.on('close', () => {
    closed = true;
  });

  while (!closed) {
    const events = await sql<{
      event_id: string;
      event_type: string;
      payload: Record<string, unknown>;
    }>`
      select event_id, event_type, payload
      from mock_gateway.events
      where event_id > ${cursor}::bigint
      order by event_id asc
      limit 100
    `.execute(db);

    for (const event of events.rows) {
      cursor = event.event_id;
      const payload = JSON.stringify({ ...event.payload, eventId: cursor, type: event.event_type });
      reply.raw.write(`id: ${cursor}\nevent: ${event.event_type}\ndata: ${payload}\n\n`);
    }

    if (events.rows.length === 0) {
      await new Promise((resolve) => setTimeout(resolve, 300));
      if (!closed) reply.raw.write(': keep-alive\n\n');
    }
  }
});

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
