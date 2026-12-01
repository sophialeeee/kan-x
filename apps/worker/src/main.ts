import { randomUUID } from 'node:crypto';
import { closeDatabase, getDatabase, nextWsEventSequence } from '@platform/database';
import { sql } from 'kysely';
import { processOneGroupJob } from './group-jobs.js';
import { consumeGatewayEventsOnce } from './gateway-events.js';
import { processOneAgentRun } from './agent-jobs.js';
import { processOneSend } from './send-jobs.js';
import { processOneSequenceStep, replanExpiredSequenceSteps } from './sequence-jobs.js';
import { expireOldMedia, processOneMediaCleanup, processOneMediaDownload } from './media-jobs.js';

const workerId = `${process.env.WORKER_ID ?? 'worker'}-${randomUUID()}`;
const leaseName = 'gateway-sse-consumer';
const leaseDurationMs = 10_000;
const pollIntervalMs = Number.parseInt(process.env.WORKER_POLL_INTERVAL_MS ?? '500', 10);
const db = getDatabase();
let isStopping = false;
let tickInProgress = false;
let sendInProgress = false;
let leaseOwned = false;
let leaseRenewalInProgress = false;
let sequenceSchedulesRecovered = false;
let lastMediaSweepAt = 0;
const shutdownController = new AbortController();

async function acquireOrRenewLease(): Promise<boolean> {
  const now = new Date();
  const leaseUntil = new Date(now.getTime() + leaseDurationMs);
  const claimed = await sql<{ owner_id: string }>`
    insert into worker_leases(lease_name, owner_id, lease_until)
    values (${leaseName}, ${workerId}, ${leaseUntil})
    on conflict (lease_name) do update set
      owner_id = excluded.owner_id,
      lease_until = excluded.lease_until,
      generation = worker_leases.generation +
        case when worker_leases.owner_id = excluded.owner_id then 0 else 1 end,
      updated_at = ${now}
    where worker_leases.lease_until <= ${now}
       or worker_leases.owner_id = excluded.owner_id
    returning owner_id
  `.execute(db);
  return claimed.rows[0]?.owner_id === workerId;
}

async function recoverExpiredRateLimits(): Promise<void> {
  const lastSeq = await db.transaction().execute(async (trx) => {
    const now = new Date();
    let sequence: string | null = null;
    const expired = await trx
      .selectFrom('accounts')
      .select(['id', 'status'])
      .where('status', '=', 'rate_limited')
      .where('rate_limited_until', '<=', now)
      .forUpdate()
      .skipLocked()
      .execute();

    for (const account of expired) {
      const updated = await trx
        .updateTable('accounts')
        .set((eb) => ({
          status: 'online',
          rate_limited_until: null,
          version: eb('version', '+', 1),
          updated_at: now,
        }))
        .where('id', '=', account.id)
        .where('status', '=', 'rate_limited')
        .returning('id')
        .executeTakeFirst();
      if (!updated) continue;

      await trx
        .insertInto('account_transitions')
        .values({
          account_id: account.id,
          from_status: 'rate_limited',
          to_status: 'online',
          source: 'rate_limit_expired',
          actor_user_id: null,
        })
        .execute();
      const seq = await nextWsEventSequence(trx);
      sequence = seq;
      await trx
        .insertInto('ws_events')
        .values({
          seq,
          type: 'account_status_changed',
          payload: { accountId: account.id, from: 'rate_limited', to: 'online', source: 'timer' },
        })
        .execute();
    }
    return sequence;
  });
  if (lastSeq !== null) await sql`select pg_notify('ws_events', ${String(lastSeq)})`.execute(db);
}

async function renewLease(): Promise<void> {
  if (leaseRenewalInProgress || isStopping) return;
  leaseRenewalInProgress = true;
  try {
    leaseOwned = await acquireOrRenewLease();
  } catch (error) {
    leaseOwned = false;
    console.error({ error, workerId }, 'Worker lease renewal failed');
  } finally {
    leaseRenewalInProgress = false;
  }
}

async function runGatewayEventConsumer(): Promise<void> {
  while (!isStopping) {
    if (!leaseOwned) {
      await new Promise((resolve) => setTimeout(resolve, 500));
      continue;
    }
    try {
      await consumeGatewayEventsOnce(workerId, shutdownController.signal, () => leaseOwned);
    } catch (error) {
      if (!isStopping && leaseOwned) {
        console.warn({ error, workerId }, 'Gateway SSE disconnected; reconnecting from checkpoint');
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
  }
}

async function tick(): Promise<void> {
  if (tickInProgress || isStopping) return;
  if (!leaseOwned) return;
  tickInProgress = true;
  try {
    if (!sequenceSchedulesRecovered) {
      await replanExpiredSequenceSteps();
      sequenceSchedulesRecovered = true;
    }
    await recoverExpiredRateLimits();
    await processOneGroupJob(workerId);
    await sendTick();
    await processOneAgentRun(workerId);
    await processOneSequenceStep();
    await processOneMediaDownload(workerId);
    await processOneMediaCleanup();
    if (Date.now() - lastMediaSweepAt >= 60 * 60 * 1000) {
      await expireOldMedia();
      lastMediaSweepAt = Date.now();
    }
  } catch (error) {
    console.error({ error, workerId }, 'Worker tick failed; durable work will retry');
  } finally {
    tickInProgress = false;
  }
}

async function sendTick(): Promise<void> {
  // Keep durable sends moving while an Agent tool waits for its delivery result.
  if (sendInProgress || isStopping || !leaseOwned) return;
  sendInProgress = true;
  try {
    await processOneSend();
  } catch (error) {
    console.error({ error, workerId }, 'Send worker tick failed; queued messages will retry');
  } finally {
    sendInProgress = false;
  }
}

console.info({ workerId, pollIntervalMs }, 'Worker started');
const timer = setInterval(() => void tick(), pollIntervalMs);
const sendTimer = setInterval(() => void sendTick(), Math.min(pollIntervalMs, 250));
const leaseTimer = setInterval(() => void renewLease(), Math.floor(leaseDurationMs / 3));
const eventConsumer = runGatewayEventConsumer();
void renewLease().then(() => tick());

async function shutdown(): Promise<void> {
  if (isStopping) return;
  isStopping = true;
  leaseOwned = false;
  clearInterval(timer);
  clearInterval(sendTimer);
  clearInterval(leaseTimer);
  shutdownController.abort();
  await eventConsumer;
  while (tickInProgress || sendInProgress || leaseRenewalInProgress) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  await sql`
    update worker_leases set lease_until = now(), updated_at = now()
    where lease_name = ${leaseName} and owner_id = ${workerId}
  `.execute(db);
  await closeDatabase();
}

process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());
