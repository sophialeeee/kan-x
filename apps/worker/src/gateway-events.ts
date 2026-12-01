import { randomUUID } from 'node:crypto';
import { getDatabase, nextWsEventSequence, type Database } from '@platform/database';
import { sql } from 'kysely';
import type { Transaction } from 'kysely';
import { completeSequenceMessage } from './sequence-jobs.js';

const db = getDatabase();
const gatewayUrl = process.env.GATEWAY_URL ?? 'http://localhost:4001';
const consumerName = 'gateway-sse-consumer';
const eventReorderWindowMs = 1_250;

type GatewayEvent = {
  eventId: string;
  type: string;
  [key: string]: unknown;
};

type SseMessage = { id: string; data: string };
type DbTransaction = Transaction<Database>;

/**
 * Consume a bounded SSE connection. The connection is deliberately reopened
 * periodically so a worker that lost its lease can stop reading promptly.
 * The durable checkpoint makes reconnects safe and duplicate events harmless.
 */
export async function consumeGatewayEventsOnce(
  workerId: string,
  shutdownSignal: AbortSignal,
  stillOwnsLease: () => boolean,
): Promise<void> {
  const checkpoint = await sql<{ safe_event_id: string | number }>`
    select safe_event_id from gateway_checkpoints where consumer_name = ${consumerName}
  `.execute(db);
  const since = checkpoint.rows[0]?.safe_event_id ?? 0;
  const connectionController = new AbortController();
  const requestSignal = AbortSignal.any([shutdownSignal, connectionController.signal]);
  const leaseWatch = setInterval(() => {
    if (!stillOwnsLease()) connectionController.abort();
  }, 500);

  let response: Response;
  try {
    response = await fetch(`${gatewayUrl}/events?since=${encodeURIComponent(String(since))}`, {
      signal: requestSignal,
    });
  } catch (error) {
    if (!shutdownSignal.aborted && stillOwnsLease()) throw error;
    return;
  } finally {
    if (shutdownSignal.aborted || connectionController.signal.aborted) clearInterval(leaseWatch);
  }
  if (!response.ok || !response.body) {
    clearInterval(leaseWatch);
    throw new Error(`Gateway SSE returned HTTP ${response.status}`);
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  try {
    while (!shutdownSignal.aborted) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      let boundary = buffer.indexOf('\n\n');
      while (boundary >= 0) {
        const block = buffer.slice(0, boundary).replaceAll('\r', '');
        buffer = buffer.slice(boundary + 2);
        const message = parseSseMessage(block);
        if (message) await persistGatewayEvent(workerId, message);
        boundary = buffer.indexOf('\n\n');
      }
      await processReadyGatewayEvents(workerId);
    }
  } finally {
    await reader.cancel().catch(() => undefined);
    clearInterval(leaseWatch);
  }
}

function parseSseMessage(block: string): SseMessage | null {
  let id = '';
  const data: string[] = [];
  for (const line of block.split('\n')) {
    if (line.startsWith('id:')) id = line.slice(3).trim();
    else if (line.startsWith('data:')) data.push(line.slice(5).trimStart());
  }
  return id && data.length > 0 ? { id, data: data.join('\n') } : null;
}

async function persistGatewayEvent(workerId: string, message: SseMessage): Promise<void> {
  if (!/^[1-9]\d*$/.test(message.id)) {
    throw new Error(`Gateway sent an invalid SSE event id: ${message.id}`);
  }
  const eventId = message.id;

  let event: GatewayEvent | null = null;
  let processingError: string | null = null;
  try {
    const parsed = JSON.parse(message.data) as unknown;
    if (
      typeof parsed !== 'object' ||
      parsed === null ||
      !('eventId' in parsed) ||
      !('type' in parsed) ||
      (parsed.eventId !== eventId &&
        !(
          typeof parsed.eventId === 'number' &&
          Number.isSafeInteger(parsed.eventId) &&
          String(parsed.eventId) === eventId
        )) ||
      typeof parsed.type !== 'string'
    ) {
      throw new Error('Invalid gateway event envelope');
    }
    event = { ...parsed, eventId } as GatewayEvent;
  } catch {
    processingError = 'Invalid gateway event JSON or envelope';
  }

  const validationError = event ? validateGatewayEvent(event) : processingError;
  await db.transaction().execute(async (trx) => {
    const lease = await sql<{ owner_id: string; lease_until: Date }>`
      select owner_id, lease_until from worker_leases
      where lease_name = ${consumerName} for share
    `.execute(trx);
    if (lease.rows[0]?.owner_id !== workerId || lease.rows[0].lease_until <= new Date()) {
      throw new Error('Gateway event consumer no longer owns its lease');
    }

    const inserted = await sql`
      insert into gateway_events(event_id, event_type, payload)
      values (${eventId}, ${event?.type ?? 'invalid_event'},
        ${JSON.stringify(event ?? { raw: message.data.slice(0, 2_000) })}::jsonb)
      on conflict (event_id) do nothing
      returning event_id
    `.execute(trx);
    if (!inserted.rows.length || !validationError) return;

    await sql`
      update gateway_events set processed_at = now(), error_text = ${validationError}
      where event_id = ${eventId}
    `.execute(trx);
    await appendWsEvent(trx, 'gateway_event_failed', {
      eventId,
      eventType: event?.type ?? 'invalid_event',
      error: validationError,
    });
  });
}

async function processReadyGatewayEvents(workerId: string): Promise<void> {
  const batch = await db.transaction().execute(async (trx) => {
    const lease = await sql<{ owner_id: string; lease_until: Date }>`
      select owner_id, lease_until from worker_leases
      where lease_name = ${consumerName} for share
    `.execute(trx);
    if (lease.rows[0]?.owner_id !== workerId || lease.rows[0].lease_until <= new Date()) {
      throw new Error('Gateway event consumer no longer owns its lease');
    }

    await sql`
      insert into gateway_checkpoints(consumer_name, safe_event_id)
      values (${consumerName}, 0) on conflict (consumer_name) do nothing
    `.execute(trx);
    const checkpoint = await sql<{ safe_event_id: string | number }>`
      select safe_event_id from gateway_checkpoints
      where consumer_name = ${consumerName} for update
    `.execute(trx);
    const current = String(checkpoint.rows[0]?.safe_event_id ?? '0');

    // Wait out the gateway's documented reordering window, then process every
    // persisted event up to the stable watermark in eventId order. IDs may gap.
    const watermarkRow = await sql<{ watermark: string | number | null }>`
      select max(event_id) as watermark from gateway_events
      where received_at <= now() - (${eventReorderWindowMs} * interval '1 millisecond')
    `.execute(trx);
    const watermark = String(watermarkRow.rows[0]?.watermark ?? current);
    if (BigInt(watermark) <= BigInt(current)) {
      return {
        current,
        watermark: current,
        pending: [] as Array<{ event_id: string | number; payload: GatewayEvent }>,
      };
    }

    const pending = await sql<{ event_id: string | number; payload: GatewayEvent }>`
      select event_id, payload from gateway_events
      where processed_at is null
        and event_id > ${current}::bigint and event_id <= ${watermark}::bigint
      order by event_id asc limit 500
    `.execute(trx);
    return { current, watermark, pending: pending.rows };
  });
  let safeEventId = batch.current;
  for (const row of batch.pending) {
    const eventId = String(row.event_id);
    try {
      await db.transaction().execute(async (trx) => {
        const lease = await sql<{ owner_id: string; lease_until: Date }>`
          select owner_id, lease_until from worker_leases
          where lease_name = ${consumerName} for share
        `.execute(trx);
        if (lease.rows[0]?.owner_id !== workerId || lease.rows[0].lease_until <= new Date()) {
          throw new Error('Gateway event consumer no longer owns its lease');
        }
        const checkpoint = await sql<{ safe_event_id: string | number }>`
          select safe_event_id from gateway_checkpoints
          where consumer_name = ${consumerName} for update
        `.execute(trx);
        if (BigInt(String(checkpoint.rows[0]?.safe_event_id ?? '0')) >= BigInt(eventId)) return;

        const wsEvent = await applyDomainEvent(trx, row.payload);
        await sql`
          update gateway_events set processed_at = now(), error_text = null
          where event_id = ${eventId}::bigint and processed_at is null
        `.execute(trx);
        if (wsEvent) await appendWsEvent(trx, wsEvent.type, wsEvent.payload);
        await sql`
          update gateway_checkpoints set safe_event_id = ${eventId}, updated_at = now()
          where consumer_name = ${consumerName}
        `.execute(trx);
      });
      safeEventId = eventId;
    } catch (error) {
      const message =
        error instanceof Error ? error.message.slice(0, 500) : 'Gateway event processing failed';
      console.error('Gateway event processing failed', { workerId, eventId, message });
      try {
        await db.transaction().execute(async (trx) => {
          const prior = await sql<{ error_text: string | null }>`
            select error_text from gateway_events where event_id = ${eventId}::bigint for update
          `.execute(trx);
          if (prior.rows[0]?.error_text === message) return;
          await sql`
            update gateway_events set error_text = ${message}
            where event_id = ${eventId}::bigint and processed_at is null
          `.execute(trx);
          await appendWsEvent(trx, 'inconsistency', {
            kind: 'gateway_event_processing',
            ref: String(eventId),
            message,
          });
        });
      } catch {
        // The event remains durable in gateway_events and will be retried.
      }
      return;
    }
  }

  // Advancing across gaps is safe because the watermark is based on the
  // protocol's bounded delivery reordering, not on contiguous event IDs.
  if (batch.pending.length < 500 && BigInt(batch.watermark) > BigInt(safeEventId)) {
    await db.transaction().execute(async (trx) => {
      const lease = await sql<{ owner_id: string; lease_until: Date }>`
        select owner_id, lease_until from worker_leases
        where lease_name = ${consumerName} for share
      `.execute(trx);
      if (lease.rows[0]?.owner_id !== workerId || lease.rows[0].lease_until <= new Date()) return;
      const checkpoint = await sql<{ safe_event_id: string | number }>`
        select safe_event_id from gateway_checkpoints
        where consumer_name = ${consumerName} for update
      `.execute(trx);
      if (BigInt(String(checkpoint.rows[0]?.safe_event_id ?? '0')) < BigInt(batch.watermark)) {
        await sql`
          update gateway_checkpoints set safe_event_id = ${batch.watermark}, updated_at = now()
          where consumer_name = ${consumerName}
        `.execute(trx);
      }
    });
  }
}

function validateGatewayEvent(event: GatewayEvent): string | null {
  try {
    if (event.type === 'message') {
      stringField(event, 'groupId');
      stringField(event, 'msgId');
      stringField(event, 'senderPlatformUserId');
      stringField(event, 'text');
      dateField(event, 'sentAt');
      optionalStringField(event, 'mediaUrl');
    } else if (event.type === 'message_sent') {
      stringField(event, 'clientMsgId');
      stringField(event, 'msgId');
      dateField(event, 'sentAt');
    } else if (event.type === 'message_failed') {
      stringField(event, 'clientMsgId');
      if (!['GROUP_WRITE_FORBIDDEN', 'ACCOUNT_SUSPENDED'].includes(stringField(event, 'code'))) {
        return 'Unsupported message_failed code';
      }
    } else if (event.type === 'member_joined' || event.type === 'member_left') {
      stringField(event, 'groupId');
      stringField(event, 'platformUserId');
    } else if (event.type === 'account_status') {
      stringField(event, 'accountId');
      if (!['suspended', 'session_expired'].includes(stringField(event, 'status'))) {
        return 'Unsupported account status';
      }
    } else {
      return `Unsupported gateway event type: ${event.type}`;
    }
    return null;
  } catch (error) {
    return error instanceof Error ? error.message.slice(0, 500) : 'Invalid gateway event';
  }
}

async function applyDomainEvent(
  trx: DbTransaction,
  event: GatewayEvent,
): Promise<{ type: string; payload: unknown } | null> {
  if (event.type === 'message') {
    const groupId = stringField(event, 'groupId');
    const msgId = stringField(event, 'msgId');
    const senderPlatformUserId = stringField(event, 'senderPlatformUserId');
    const text = stringField(event, 'text');
    const sentAt = dateField(event, 'sentAt');
    const clientMsgId = optionalStringField(event, 'clientMsgId');
    const mediaUrl = optionalStringField(event, 'mediaUrl');
    const group = await sql<{ id: string }>`
      select id from groups where gateway_group_id = ${groupId}
    `.execute(trx);
    if (!group.rows[0]) return null;
    const account = await sql<{ id: string | null }>`
      select id from accounts where platform_user_id = ${senderPlatformUserId}
    `.execute(trx);
    const isOwn = Boolean(account.rows[0]);
    let messageId: string | undefined;
    let isNewInbound = false;
    if (clientMsgId) {
      const linked = await sql<{ id: string }>`
        update messages
        set gateway_msg_id = ${msgId}, sender_account_id = ${account.rows[0]?.id ?? null},
            sender_platform_user_id = ${senderPlatformUserId}, text = ${text}, sent_at = ${sentAt},
            media_url = coalesce(messages.media_url, ${mediaUrl}::text),
            media_download_status = case
              when messages.media_url is null and ${mediaUrl}::text is not null then 'pending'
              else messages.media_download_status end,
            delivery_status = case when delivery_status in ('failed', 'cancelled')
              then delivery_status else 'sent' end,
            updated_at = now()
        where group_id = ${group.rows[0].id} and client_msg_id = ${clientMsgId}
        returning id
      `.execute(trx);
      messageId = linked.rows[0]?.id;
    }
    if (!messageId) {
      const inserted = await sql<{ id: string; inserted: boolean }>`
        insert into messages(
          group_id, gateway_msg_id, client_msg_id, sender_account_id,
          sender_platform_user_id, text, sent_at, received_at, is_own, delivery_status,
          media_url, media_download_status
        ) values (
          ${group.rows[0].id}, ${msgId}, ${clientMsgId}, ${account.rows[0]?.id ?? null},
          ${senderPlatformUserId}, ${text}, ${sentAt}, now(), ${isOwn}, 'sent',
          ${mediaUrl}, ${mediaUrl ? 'pending' : 'none'}
        )
        on conflict (group_id, gateway_msg_id) where gateway_msg_id is not null
        do update set
          client_msg_id = coalesce(messages.client_msg_id, excluded.client_msg_id),
          sender_account_id = coalesce(messages.sender_account_id, excluded.sender_account_id),
          sender_platform_user_id = excluded.sender_platform_user_id,
          text = excluded.text,
          sent_at = excluded.sent_at,
          media_url = coalesce(messages.media_url, excluded.media_url),
          media_download_status = case
            when messages.media_url is null and excluded.media_url is not null then 'pending'
            else messages.media_download_status end,
          is_own = messages.is_own or excluded.is_own,
          delivery_status = case when messages.delivery_status in ('failed', 'cancelled')
            then messages.delivery_status else 'sent' end,
          updated_at = now()
        returning id, (xmax = 0) as inserted
      `.execute(trx);
      messageId = inserted.rows[0]?.id;
      isNewInbound = inserted.rows[0]?.inserted ?? false;
    }
    if (!messageId) throw new Error('Gateway message could not be correlated to a local record');
    if (isOwn && clientMsgId) {
      await sql`
        update message_send_attempts set state = 'sent', completed_at = now(), error_code = null
        where message_id = ${messageId} and state in ('dispatching', 'accepted', 'unknown')
      `.execute(trx);
    }
    const agentRunId =
      isOwn || !isNewInbound ? null : await queueAgentTrigger(trx, group.rows[0].id, messageId);
    return {
      type: 'message_created',
      payload: { groupId: group.rows[0].id, messageId, gatewayMsgId: msgId, agentRunId },
    };
  }

  if (event.type === 'message_sent') {
    const clientMsgId = stringField(event, 'clientMsgId');
    const msgId = stringField(event, 'msgId');
    const sentAt = dateField(event, 'sentAt');
    const message = await sql<{ id: string; group_id: string }>`
      update messages
      set gateway_msg_id = ${msgId}, sent_at = ${sentAt}, delivery_status = 'sent',
          error_code = null, updated_at = now()
      where client_msg_id = ${clientMsgId}
        and delivery_status not in ('failed', 'cancelled')
      returning id, group_id
    `.execute(trx);
    if (!message.rows[0]) return null;
    await sql`
      update message_send_attempts set state = 'sent', completed_at = now(), error_code = null
      where message_id = ${message.rows[0].id} and state in ('dispatching', 'accepted', 'unknown')
    `.execute(trx);
    await completeSequenceMessage(trx, message.rows[0].id, 'sent', sentAt);
    return {
      type: 'message_updated',
      payload: { groupId: message.rows[0].group_id, messageId: message.rows[0].id, status: 'sent' },
    };
  }

  if (event.type === 'message_failed') {
    const clientMsgId = stringField(event, 'clientMsgId');
    const code = stringField(event, 'code');
    const message = await sql<{
      id: string;
      group_id: string;
      sender_account_id: string | null;
      delivery_status: string;
    }>`
      select id, group_id, sender_account_id, delivery_status
      from messages where client_msg_id = ${clientMsgId}
      order by created_at asc, id asc limit 1 for update
    `.execute(trx);
    const row = message.rows[0];
    if (!row || row.delivery_status === 'sent' || row.delivery_status === 'cancelled') return null;

    if (code === 'ACCOUNT_SUSPENDED' && row.sender_account_id) {
      await applyTerminalAccountStatus(trx, row.sender_account_id, 'suspended');
    }
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'failed', error_code: code, updated_at: new Date() })
      .where('id', '=', row.id)
      .where('delivery_status', 'not in', ['sent', 'cancelled'])
      .execute();
    await completeSequenceMessage(trx, row.id, 'failed', new Date(), code);

    if (code === 'GROUP_WRITE_FORBIDDEN') {
      await makeGroupUnreachableFromEvent(trx, row.group_id, row.id);
    }
    return {
      type: 'message_failed',
      payload: { groupId: row.group_id, messageId: row.id, clientMsgId, errorCode: code },
    };
  }

  if (event.type === 'account_status') {
    const accountId = stringField(event, 'accountId');
    const status = stringField(event, 'status') as 'suspended' | 'session_expired';
    const changed = await applyTerminalAccountStatus(trx, accountId, status);
    if (!changed) return null;
    return null;
  }

  if (event.type === 'member_joined') {
    const gatewayGroupId = stringField(event, 'groupId');
    const platformUserId = stringField(event, 'platformUserId');
    const group = await sql<{ id: string }>`
      select id from groups where gateway_group_id = ${gatewayGroupId}
    `.execute(trx);
    if (!group.rows[0]) return null;
    const account = await sql<{ id: string | null }>`
      select id from accounts where platform_user_id = ${platformUserId}
    `.execute(trx);
    await sql`
      insert into group_members(group_id, account_id, platform_user_id, role, joined_at, left_at)
      values (${group.rows[0].id}, ${account.rows[0]?.id ?? null}, ${platformUserId}, 'member', now(), null)
      on conflict (group_id, platform_user_id) do update set
        account_id = coalesce(group_members.account_id, excluded.account_id),
        left_at = null,
        joined_at = coalesce(group_members.joined_at, excluded.joined_at)
    `.execute(trx);
    return {
      type: 'group_member_joined',
      payload: {
        groupId: group.rows[0].id,
        accountId: account.rows[0]?.id ?? null,
        platformUserId,
      },
    };
  }

  if (event.type === 'member_left') {
    const gatewayGroupId = stringField(event, 'groupId');
    const platformUserId = stringField(event, 'platformUserId');
    const group = await sql<{ id: string }>`
      select id from groups where gateway_group_id = ${gatewayGroupId}
    `.execute(trx);
    if (!group.rows[0]) return null;
    const member = await sql<{ account_id: string | null }>`
      update group_members set left_at = now()
      where group_id = ${group.rows[0].id} and platform_user_id = ${platformUserId}
        and left_at is null
      returning account_id
    `.execute(trx);
    if (!member.rows[0]) return null;
    return {
      type: 'group_member_left',
      payload: { groupId: group.rows[0].id, accountId: member.rows[0].account_id, platformUserId },
    };
  }

  return null;
}

async function applyTerminalAccountStatus(
  trx: DbTransaction,
  accountId: string,
  status: 'suspended' | 'session_expired',
): Promise<boolean> {
  const account = await trx
    .selectFrom('accounts')
    .select('status')
    .where('id', '=', accountId)
    .forUpdate()
    .executeTakeFirst();
  if (!account) return false;
  if (
    account.status === status ||
    account.status === 'suspended' ||
    account.status === 'session_expired'
  ) {
    return false;
  }

  const now = new Date();
  await trx
    .updateTable('accounts')
    .set((eb) => ({
      status,
      rate_limited_until: null,
      version: eb('version', '+', 1),
      updated_at: now,
    }))
    .where('id', '=', accountId)
    .execute();
  await trx
    .insertInto('account_transitions')
    .values({
      account_id: accountId,
      from_status: account.status,
      to_status: status,
      source: 'gateway_event',
      actor_user_id: null,
    })
    .execute();
  await trx
    .updateTable('group_members')
    .set({ left_at: now })
    .where('account_id', '=', accountId)
    .where('left_at', 'is', null)
    .execute();
  const cancelled = await trx
    .updateTable('messages')
    .set({ delivery_status: 'cancelled', error_code: 'ACCOUNT_TERMINAL', updated_at: now })
    .where('sender_account_id', '=', accountId)
    .where('delivery_status', '=', 'queued')
    .returning('id')
    .execute();
  for (const message of cancelled) {
    await completeSequenceMessage(trx, message.id, 'skipped', now, 'ACCOUNT_TERMINAL');
  }
  await appendWsEvent(trx, 'account_status_changed', {
    accountId,
    from: account.status,
    to: status,
    source: 'gateway',
  });
  await appendWsEvent(trx, 'account_terminal', { accountId, status });
  return true;
}

async function makeGroupUnreachableFromEvent(
  trx: DbTransaction,
  groupId: string,
  failedMessageId: string,
): Promise<void> {
  const now = new Date();
  const changedGroup = await trx
    .updateTable('groups')
    .set({ status: 'unreachable', updated_at: now })
    .where('id', '=', groupId)
    .where('status', '=', 'active')
    .returning('id')
    .executeTakeFirst();
  if (changedGroup) {
    await appendWsEvent(trx, 'group_status_changed', {
      groupId,
      status: 'unreachable',
      source: 'gateway',
    });
  }
  const queued = await trx
    .updateTable('messages')
    .set({ delivery_status: 'failed', error_code: 'GROUP_UNREACHABLE', updated_at: now })
    .where('group_id', '=', groupId)
    .where('delivery_status', '=', 'queued')
    .returning('id')
    .execute();
  for (const message of queued) {
    if (message.id !== failedMessageId) {
      await completeSequenceMessage(trx, message.id, 'failed', now, 'GROUP_UNREACHABLE');
    }
  }
  await sql`
    update sequence_runs set status = 'stopped', finished_at = ${now}
    where group_id = ${groupId} and status = 'running'
  `.execute(trx);
  await sql`
    update agent_runs set status = 'cancelled', finish_reason = 'cancelled', finished_at = ${now}
    where group_id = ${groupId} and status = 'running'
  `.execute(trx);
}

async function queueAgentTrigger(
  trx: DbTransaction,
  groupId: string,
  messageId: string,
): Promise<string | null> {
  const group = await sql<{ agent_enabled: boolean }>`
    select agent_enabled from groups where id = ${groupId} for update
  `.execute(trx);
  if (!group.rows[0]?.agent_enabled) return null;

  const running = await sql<{ id: string }>`
    select id from agent_runs where group_id = ${groupId} and status = 'running' for update
  `.execute(trx);
  if (running.rows[0]) {
    await sql`
      insert into pending_agent_triggers(agent_run_id, message_id)
      values (${running.rows[0].id}, ${messageId}) on conflict do nothing
    `.execute(trx);
    return running.rows[0].id;
  }
  return createAgentRun(trx, groupId, [messageId]);
}

export async function createAgentRun(
  trx: DbTransaction,
  groupId: string,
  messageIds: string[],
): Promise<string> {
  const ordered = await sql<{
    id: string;
    gateway_msg_id: string | null;
    sender_platform_user_id: string | null;
    text: string;
    sent_at: Date;
    local_file_path: string | null;
  }>`
    select id, gateway_msg_id, sender_platform_user_id, text, sent_at, local_file_path
    from messages where id = any(${messageIds})
    order by sent_at asc, id asc
    for update
  `.execute(trx);
  const [group, ownAccounts] = await Promise.all([
    sql<{ gateway_group_id: string | null; auto_kick_enabled: boolean }>`
      select gateway_group_id, auto_kick_enabled from groups where id = ${groupId}
    `.execute(trx),
    sql<{ platform_user_id: string }>`
      select platform_user_id from accounts where platform_user_id is not null
    `.execute(trx),
  ]);
  const runId = randomUUID();
  const inserted = await sql<{ id: string }>`
    insert into agent_runs(run_id, group_id, status, trigger_message_ids)
    values (${runId}, ${groupId}, 'running', ${messageIds}::uuid[])
    returning id
  `.execute(trx);
  const id = inserted.rows[0]?.id;
  if (!id) throw new Error('Agent run could not be created');
  const mediaMessageIds = ordered.rows
    .filter((message) => message.local_file_path !== null)
    .map((message) => message.id);
  if (mediaMessageIds.length > 0) {
    await sql`
      insert into agent_media_references(agent_run_id, message_id)
      select ${id}::uuid, message_id
      from unnest(${mediaMessageIds}::uuid[]) as message_id
      on conflict do nothing
    `.execute(trx);
  }
  const context = {
    groupId: group.rows[0]?.gateway_group_id ?? groupId,
    triggerMessages: ordered.rows.map((message) => ({
      msgId: message.gateway_msg_id ?? message.id,
      senderPlatformUserId: message.sender_platform_user_id ?? '',
      text: message.text,
      sentAt: message.sent_at.toISOString(),
    })),
    policy: { autoKickEnabled: group.rows[0]?.auto_kick_enabled ?? false },
    ownPlatformUserIds: ownAccounts.rows.map((account) => account.platform_user_id),
  };
  const transcript = [
    {
      role: 'user',
      content: [{ type: 'text', text: JSON.stringify(context) }],
    },
  ];
  await sql`
    insert into agent_transcripts(agent_run_id, transcript)
    values (${id}, ${JSON.stringify(transcript)}::jsonb)
  `.execute(trx);
  await appendWsEvent(trx, 'agent_run', {
    runId: id,
    groupId,
    status: 'running',
    endReason: null,
  });
  return id;
}

export async function appendWsEvent(
  trx: DbTransaction,
  type: string,
  payload: unknown,
): Promise<void> {
  const seq = await nextWsEventSequence(trx);
  await trx.insertInto('ws_events').values({ seq, type, payload }).execute();
  await sql`select pg_notify('ws_events', ${String(seq)})`.execute(trx);
}

function stringField(event: GatewayEvent, key: string): string {
  const value = event[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new Error(`Gateway event ${event.eventId} is missing ${key}`);
  }
  return value;
}

function optionalStringField(event: GatewayEvent, key: string): string | null {
  const value = event[key];
  return typeof value === 'string' && value.length > 0 ? value : null;
}

function dateField(event: GatewayEvent, key: string): Date {
  const value = stringField(event, key);
  const date = new Date(value);
  if (Number.isNaN(date.getTime()))
    throw new Error(`Gateway event ${event.eventId} has invalid ${key}`);
  return date;
}
