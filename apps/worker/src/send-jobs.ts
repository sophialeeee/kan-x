import { getDatabase } from '@platform/database';
import { sql } from 'kysely';
import { z } from 'zod';
import { completeSequenceMessage } from './sequence-jobs.js';
import { appendWsEvent } from './gateway-events.js';

const db = getDatabase();
const gatewayUrl = process.env.GATEWAY_URL ?? 'http://localhost:4001';
const gatewayErrorSchema = z.object({
  error: z.object({ code: z.string().optional() }).optional(),
});

type PendingMessage = {
  id: string;
  group_id: string;
  gateway_group_id: string;
  group_status: string;
  sender_account_id: string;
  status: string;
  account_status: string;
  rate_limited_until: Date | null;
  client_msg_id: string;
  text: string;
  created_at: Date;
};
type SendAttempt = { attempt_no: number; started_at: Date };

export async function processOneSend(): Promise<void> {
  const message = await findNextMessage();
  if (!message) return;

  if (message.status === 'accepted' || message.status === 'unknown') {
    await reconcileMessage(message);
    return;
  }
  if (message.status === 'dispatching') {
    const attempt = await latestAttempt(message.id);
    if (!attempt || Date.now() - attempt.started_at.getTime() < 10_000) return;
    await setMessageStatus(message.id, 'unknown', 'NETWORK_TIMEOUT');
    await updateAttempt(message.id, attempt.attempt_no, 'unknown', 'NETWORK_TIMEOUT');
    await reconcileMessage({ ...message, status: 'unknown' });
    return;
  }

  if (message.group_status !== 'active') {
    await failMessage(message, 'GROUP_UNREACHABLE');
    return;
  }
  if (message.account_status === 'rate_limited') return;
  if (message.account_status !== 'online') {
    await failMessage(message, 'ACCOUNT_UNAVAILABLE');
    return;
  }
  if (message.rate_limited_until && message.rate_limited_until > new Date()) return;

  const attemptNo = await beginAttempt(message);
  if (attemptNo === null) return;
  let response: Response;
  try {
    response = await fetch(
      `${gatewayUrl}/groups/${encodeURIComponent(message.gateway_group_id)}/send`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          accountId: message.sender_account_id,
          clientMsgId: message.client_msg_id,
          text: message.text,
        }),
        signal: AbortSignal.timeout(10_000),
      },
    );
  } catch {
    await setMessageStatus(message.id, 'unknown', 'NETWORK_TIMEOUT');
    await updateAttempt(message.id, attemptNo, 'unknown', 'NETWORK_TIMEOUT');
    return;
  }

  if (response.status === 202) {
    await markAccepted(message.id, attemptNo);
    await reconcileMessage({ ...message, status: 'accepted' });
    return;
  }

  const { code, details } = await responseError(response);
  if (response.status === 429 || code === 'RATE_LIMITED') {
    const seconds = z.object({ retryAfterSeconds: z.number().positive() }).safeParse(details);
    await applyRateLimit(message, seconds.success ? seconds.data.retryAfterSeconds : 30, attemptNo);
    return;
  }
  if (response.status === 504 || response.status === 503) {
    await setMessageStatus(message.id, 'unknown', code || 'NETWORK_TIMEOUT');
    await updateAttempt(
      message.id,
      attemptNo,
      'unknown',
      code || 'NETWORK_TIMEOUT',
      response.status,
    );
    return;
  }
  if (code === 'ACCOUNT_SUSPENDED' || code === 'SESSION_EXPIRED') {
    await makeAccountTerminal(message, code, attemptNo);
    return;
  }
  if (code === 'GROUP_WRITE_FORBIDDEN') {
    await makeGroupUnreachable(message, attemptNo);
    return;
  }

  await failMessage(message, code || 'SEND_FAILED', attemptNo, response.status);
}

async function findNextMessage(): Promise<PendingMessage | undefined> {
  const result = await sql<PendingMessage>`
    select
      m.id, m.group_id, g.gateway_group_id, g.status as group_status, m.sender_account_id,
      m.delivery_status as status, a.status as account_status,
      a.rate_limited_until, m.client_msg_id, m.text, m.created_at
    from messages m
    join groups g on g.id = m.group_id
    join accounts a on a.id = m.sender_account_id
    where m.delivery_status in ('queued', 'dispatching', 'accepted', 'unknown')
      and not exists (
        select 1 from messages earlier
        where earlier.sender_account_id = m.sender_account_id
          and earlier.delivery_status in ('queued', 'dispatching', 'accepted', 'unknown')
          and (earlier.created_at, earlier.id) < (m.created_at, m.id)
      )
    order by m.created_at asc, m.id asc
    limit 25
  `.execute(db);
  const now = Date.now();
  return result.rows.find(
    (message) =>
      message.account_status !== 'rate_limited' ||
      !message.rate_limited_until ||
      message.rate_limited_until.getTime() <= now,
  );
}

async function beginAttempt(message: PendingMessage): Promise<number | null> {
  return db.transaction().execute(async (trx) => {
    const latest = await sql<{ attempt_no: number }>`
      select coalesce(max(attempt_no), 0) as attempt_no from message_send_attempts where message_id = ${message.id}
    `.execute(trx);
    const attemptNo = (latest.rows[0]?.attempt_no ?? 0) + 1;
    const claimed = await trx
      .updateTable('messages')
      .set({ delivery_status: 'dispatching', error_code: null, updated_at: new Date() })
      .where('id', '=', message.id)
      .where('delivery_status', '=', 'queued')
      .returning('id')
      .executeTakeFirst();
    if (!claimed) return null;
    await sql`
      insert into message_send_attempts(message_id, attempt_no, state, fencing_generation)
      values (${message.id}, ${attemptNo}, 'dispatching', 0)
    `.execute(trx);
    return attemptNo;
  });
}

async function reconcileMessage(message: PendingMessage): Promise<void> {
  let response: Response;
  try {
    response = await fetch(
      `${gatewayUrl}/groups/${encodeURIComponent(message.gateway_group_id)}/messages/by-client-id/${encodeURIComponent(message.client_msg_id)}`,
      { signal: AbortSignal.timeout(5_000) },
    );
  } catch {
    return;
  }

  if (response.ok) {
    const result = z
      .object({ msgId: z.string(), sentAt: z.string().datetime() })
      .safeParse(await response.json());
    if (!result.success) return;
    await db.transaction().execute(async (trx) => {
      await trx
        .updateTable('messages')
        .set({
          gateway_msg_id: result.data.msgId,
          sent_at: new Date(result.data.sentAt),
          delivery_status: 'sent',
          error_code: null,
          updated_at: new Date(),
        })
        .where('id', '=', message.id)
        .where('delivery_status', 'in', ['accepted', 'unknown', 'dispatching'])
        .execute();
      await sql`
        update message_send_attempts set state = 'sent', completed_at = now(), error_code = null
        where message_id = ${message.id} and state in ('accepted', 'unknown', 'dispatching')
      `.execute(trx);
    });
    return;
  }
  if (response.status !== 404 || message.status === 'accepted') return;

  const attempt = await latestAttempt(message.id);
  if (!attempt || Date.now() - attempt.started_at.getTime() < 2_000) return;
  if (attempt.attempt_no < 2) {
    await updateAttempt(message.id, attempt.attempt_no, 'failed', 'NETWORK_TIMEOUT', 404);
    await setMessageStatus(message.id, 'queued', null);
    return;
  }
  await failMessage(message, 'NETWORK_TIMEOUT', attempt.attempt_no, 404);
}

async function applyRateLimit(
  message: PendingMessage,
  retryAfterSeconds: number,
  attemptNo: number,
): Promise<void> {
  const until = new Date(Date.now() + retryAfterSeconds * 1000);
  await db.transaction().execute(async (trx) => {
    const account = await trx
      .selectFrom('accounts')
      .select('status')
      .where('id', '=', message.sender_account_id)
      .forUpdate()
      .executeTakeFirst();
    if (account?.status === 'online') {
      await trx
        .updateTable('accounts')
        .set((eb) => ({
          status: 'rate_limited',
          rate_limited_until: until,
          version: eb('version', '+', 1),
          updated_at: new Date(),
        }))
        .where('id', '=', message.sender_account_id)
        .execute();
      await trx
        .insertInto('account_transitions')
        .values({
          account_id: message.sender_account_id,
          from_status: 'online',
          to_status: 'rate_limited',
          source: 'gateway_rate_limit',
          actor_user_id: null,
        })
        .execute();
      await appendWsEvent(trx, 'account_status_changed', {
        accountId: message.sender_account_id,
        from: 'online',
        to: 'rate_limited',
        source: 'gateway',
      });
    }
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'queued', error_code: null, updated_at: new Date() })
      .where('id', '=', message.id)
      .execute();
    await sql`
      update message_send_attempts set state = 'failed', completed_at = now(), response_code = 429, error_code = 'RATE_LIMITED'
      where message_id = ${message.id} and attempt_no = ${attemptNo}
    `.execute(trx);
  });
}

async function makeAccountTerminal(
  message: PendingMessage,
  code: 'ACCOUNT_SUSPENDED' | 'SESSION_EXPIRED',
  attemptNo: number,
): Promise<void> {
  const status = code === 'ACCOUNT_SUSPENDED' ? 'suspended' : 'session_expired';
  await db.transaction().execute(async (trx) => {
    const account = await trx
      .selectFrom('accounts')
      .select('status')
      .where('id', '=', message.sender_account_id)
      .forUpdate()
      .executeTakeFirst();
    if (account && account.status !== 'suspended' && account.status !== 'session_expired') {
      await trx
        .updateTable('accounts')
        .set((eb) => ({
          status,
          rate_limited_until: null,
          version: eb('version', '+', 1),
          updated_at: new Date(),
        }))
        .where('id', '=', message.sender_account_id)
        .execute();
      await trx
        .insertInto('account_transitions')
        .values({
          account_id: message.sender_account_id,
          from_status: account.status,
          to_status: status,
          source: 'gateway_send_error',
          actor_user_id: null,
        })
        .execute();
      await trx
        .updateTable('group_members')
        .set({ left_at: new Date() })
        .where('account_id', '=', message.sender_account_id)
        .where('left_at', 'is', null)
        .execute();
      const cancelled = await trx
        .updateTable('messages')
        .set({
          delivery_status: 'cancelled',
          error_code: 'ACCOUNT_TERMINAL',
          updated_at: new Date(),
        })
        .where('sender_account_id', '=', message.sender_account_id)
        .where('delivery_status', '=', 'queued')
        .returning('id')
        .execute();
      const now = new Date();
      for (const cancelledMessage of cancelled) {
        await completeSequenceMessage(trx, cancelledMessage.id, 'skipped', now, 'ACCOUNT_TERMINAL');
      }
      await completeSequenceMessage(trx, message.id, 'skipped', now, 'ACCOUNT_TERMINAL');
      await appendWsEvent(trx, 'account_status_changed', {
        accountId: message.sender_account_id,
        from: account.status,
        to: status,
        source: 'gateway',
      });
      await appendWsEvent(trx, 'account_terminal', {
        accountId: message.sender_account_id,
        status,
      });
    }
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'failed', error_code: code, updated_at: new Date() })
      .where('id', '=', message.id)
      .execute();
    await sql`
      update message_send_attempts set state = 'failed', completed_at = now(), error_code = ${code}
      where message_id = ${message.id} and attempt_no = ${attemptNo}
    `.execute(trx);
  });
}

async function makeGroupUnreachable(message: PendingMessage, attemptNo: number): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const changedGroup = await trx
      .updateTable('groups')
      .set({ status: 'unreachable', updated_at: new Date() })
      .where('id', '=', message.group_id)
      .where('status', '=', 'active')
      .returning('id')
      .executeTakeFirst();
    if (changedGroup) {
      await appendWsEvent(trx, 'group_status_changed', {
        groupId: message.group_id,
        status: 'unreachable',
        source: 'gateway',
      });
    }
    await trx
      .updateTable('messages')
      .set({
        delivery_status: 'failed',
        error_code: 'GROUP_WRITE_FORBIDDEN',
        updated_at: new Date(),
      })
      .where('id', '=', message.id)
      .execute();
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'failed', error_code: 'GROUP_UNREACHABLE', updated_at: new Date() })
      .where('group_id', '=', message.group_id)
      .where('delivery_status', '=', 'queued')
      .execute();
    await sql`
      update sequence_runs set status = 'stopped', finished_at = now()
      where group_id = ${message.group_id} and status = 'running'
    `.execute(trx);
    await sql`
      update agent_runs set status = 'cancelled', finish_reason = 'cancelled', finished_at = now()
      where group_id = ${message.group_id} and status = 'running'
    `.execute(trx);
    await sql`
      update message_send_attempts set state = 'failed', completed_at = now(), response_code = 403, error_code = 'GROUP_WRITE_FORBIDDEN'
      where message_id = ${message.id} and attempt_no = ${attemptNo}
    `.execute(trx);
  });
}

async function failMessage(
  message: PendingMessage,
  code: string,
  attemptNo?: number,
  responseCode?: number,
): Promise<void> {
  const now = new Date();
  await db.transaction().execute(async (trx) => {
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'failed', error_code: code, updated_at: now })
      .where('id', '=', message.id)
      .execute();
    if (attemptNo !== undefined) {
      await sql`
        update message_send_attempts
        set state = 'failed', completed_at = ${now}, response_code = ${responseCode ?? null}, error_code = ${code}
        where message_id = ${message.id} and attempt_no = ${attemptNo}
      `.execute(trx);
    }
    await completeSequenceMessage(trx, message.id, 'failed', now, code);
  });
}

async function setMessageStatus(
  messageId: string,
  status: string,
  errorCode: string | null,
): Promise<void> {
  const expectedStatuses =
    status === 'queued'
      ? ['unknown']
      : status === 'accepted' || status === 'unknown'
        ? ['dispatching']
        : [];
  await db
    .updateTable('messages')
    .set({ delivery_status: status, error_code: errorCode, updated_at: new Date() })
    .where('id', '=', messageId)
    .where('delivery_status', 'in', expectedStatuses)
    .execute();
}

async function markAccepted(messageId: string, attemptNo: number): Promise<void> {
  await db.transaction().execute(async (trx) => {
    await trx
      .updateTable('messages')
      .set({ delivery_status: 'accepted', error_code: null, updated_at: new Date() })
      .where('id', '=', messageId)
      .where('delivery_status', '=', 'dispatching')
      .execute();
    await sql`
      update message_send_attempts set state = 'accepted', response_code = 202, error_code = null
      where message_id = ${messageId} and attempt_no = ${attemptNo} and state = 'dispatching'
    `.execute(trx);
  });
}

async function latestAttempt(messageId: string): Promise<SendAttempt | undefined> {
  const result = await sql<SendAttempt>`
    select attempt_no, started_at from message_send_attempts
    where message_id = ${messageId} order by attempt_no desc limit 1
  `.execute(db);
  return result.rows[0];
}

async function updateAttempt(
  messageId: string,
  attemptNo: number,
  state: string,
  errorCode: string | null,
  responseCode?: number,
): Promise<void> {
  const expectedStates =
    state === 'accepted' || state === 'unknown'
      ? ['dispatching']
      : ['dispatching', 'unknown', 'accepted'];
  await sql`
    update message_send_attempts
    set state = ${state}, error_code = ${errorCode}, response_code = ${responseCode ?? null},
      completed_at = case when ${state} in ('sent', 'failed') then now() else completed_at end
    where message_id = ${messageId} and attempt_no = ${attemptNo}
      and state = any(${expectedStates}::text[])
  `.execute(db);
}

async function responseError(response: Response): Promise<{ code: string; details: unknown }> {
  const payload = (await response.json().catch(() => null)) as unknown;
  const parsed = gatewayErrorSchema.safeParse(payload);
  const details = (payload as { error?: unknown } | null)?.error;
  return { code: parsed.success ? (parsed.data.error?.code ?? '') : '', details };
}
