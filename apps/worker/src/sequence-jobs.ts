import { randomUUID } from 'node:crypto';
import { getDatabase, nextWsEventSequence, type Database } from '@platform/database';
import { sql, type Transaction } from 'kysely';

type DbTransaction = Transaction<Database>;
const db = getDatabase();

type DueStep = {
  run_id: string;
  group_id: string;
  gateway_group_id: string | null;
  group_status: string;
  sequence_id: string;
  step_index: number;
  account_role: 'admin' | 'member';
  content_template: string;
  delay_ms: number;
  resolved_vars: unknown;
};

export async function processOneSequenceStep(): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const due = await sql<DueStep>`
      select run.id as run_id, run.group_id, group_row.gateway_group_id,
        group_row.status as group_status, run.sequence_id,
        run_step.step_index, sequence_step.account_role,
        sequence_step.content_template, sequence_step.delay_ms, run_step.resolved_vars
      from sequence_runs as run
      join groups as group_row on group_row.id = run.group_id
      join sequence_run_steps as run_step on run_step.run_id = run.id
      join sequence_steps as sequence_step
        on sequence_step.sequence_id = run.sequence_id
        and sequence_step.step_index = run_step.step_index
      where run.status = 'running'
        and run_step.status = 'scheduled'
        and run_step.scheduled_at <= now()
        and not exists (
          select 1 from sequence_run_steps as earlier
          where earlier.run_id = run.id
            and earlier.step_index < run_step.step_index
            and earlier.status not in ('sent', 'skipped')
        )
      order by run_step.scheduled_at, run.started_at, run.id, run_step.step_index
      for update of run_step skip locked
      limit 1
    `.execute(trx);
    const step = due.rows[0];
    if (!step) return;

    const now = new Date();
    if (step.group_status !== 'active' || !step.gateway_group_id) {
      await trx
        .updateTable('sequence_runs')
        .set({ status: 'stopped', finished_at: now })
        .where('id', '=', step.run_id)
        .where('status', '=', 'running')
        .execute();
      await trx
        .updateTable('sequence_run_steps')
        .set({ status: 'skipped', error_code: 'GROUP_UNAVAILABLE', completed_at: now })
        .where('run_id', '=', step.run_id)
        .where('status', '=', 'scheduled')
        .execute();
      await appendWsEvent(trx, 'sequence_run', {
        runId: step.run_id,
        groupId: step.group_id,
        status: 'stopped',
        currentStepIndex: step.step_index,
      });
      return;
    }

    const account = await sql<{
      id: string;
      platform_user_id: string | null;
      status: string;
      rate_limited_until: Date | null;
    }>`
      select account.id, account.platform_user_id, account.status, account.rate_limited_until
      from group_members as member
      join accounts as account on account.id = member.account_id
      where member.group_id = ${step.group_id}
        and member.left_at is null
        and account.status in ('online', 'rate_limited')
        and (
          (${step.account_role} = 'admin' and member.role in ('creator', 'admin'))
          or (${step.account_role} = 'member' and member.role = 'member')
        )
      order by
        case when account.status = 'online' then 0 else 1 end,
        case when member.role = 'admin' then 0 when member.role = 'creator' then 1 else 2 end,
        account.rate_limited_until nulls first,
        account.id
      limit 1
    `.execute(trx);
    const sender = account.rows[0];

    if (!sender?.platform_user_id) {
      await markScheduledStepComplete(trx, step, 'skipped', now, 'NO_MATCHING_ACCOUNT');
      return;
    }
    if (
      sender.status === 'rate_limited' &&
      sender.rate_limited_until &&
      sender.rate_limited_until > now
    ) {
      await trx
        .updateTable('sequence_run_steps')
        .set({ scheduled_at: sender.rate_limited_until })
        .where('run_id', '=', step.run_id)
        .where('step_index', '=', step.step_index)
        .where('status', '=', 'scheduled')
        .execute();
      return;
    }

    const text = renderTemplate(step.content_template, step.resolved_vars);
    const clientMsgId = randomUUID();
    const message = await trx
      .insertInto('messages')
      .values({
        group_id: step.group_id,
        client_msg_id: clientMsgId,
        sender_account_id: sender.id,
        sender_platform_user_id: sender.platform_user_id,
        text,
        sent_at: now,
        received_at: now,
        is_own: true,
        delivery_status: 'queued',
      })
      .returning('id')
      .executeTakeFirstOrThrow();
    await trx
      .updateTable('sequence_run_steps')
      .set({ status: 'queued', message_id: message.id, error_code: null })
      .where('run_id', '=', step.run_id)
      .where('step_index', '=', step.step_index)
      .where('status', '=', 'scheduled')
      .execute();
    await appendWsEvent(trx, 'sequence_run', {
      runId: step.run_id,
      groupId: step.group_id,
      status: 'running',
      currentStepIndex: step.step_index,
    });
  });
}

export async function replanExpiredSequenceSteps(): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const now = new Date();
    const expired = await sql<{ run_id: string; step_index: number; delay_ms: number }>`
      select run.id as run_id, run_step.step_index, sequence_step.delay_ms
      from sequence_runs as run
      join sequence_run_steps as run_step on run_step.run_id = run.id
      join sequence_steps as sequence_step
        on sequence_step.sequence_id = run.sequence_id
        and sequence_step.step_index = run_step.step_index
      where run.status = 'running'
        and run_step.status = 'scheduled'
        and run_step.scheduled_at <= ${now}
        and not exists (
          select 1 from sequence_run_steps as earlier
          where earlier.run_id = run.id
            and earlier.step_index < run_step.step_index
            and earlier.status not in ('sent', 'skipped')
        )
      order by run.started_at, run.id, run_step.step_index
      for update of run_step skip locked
    `.execute(trx);

    for (const step of expired.rows) {
      await trx
        .updateTable('sequence_run_steps')
        .set({ scheduled_at: new Date(now.getTime() + step.delay_ms) })
        .where('run_id', '=', step.run_id)
        .where('step_index', '=', step.step_index)
        .where('status', '=', 'scheduled')
        .execute();
    }
  });
}

export async function completeSequenceMessage(
  trx: DbTransaction,
  messageId: string,
  status: 'sent' | 'skipped' | 'failed',
  completedAt: Date,
  errorCode: string | null = null,
): Promise<void> {
  const result = await sql<{ run_id: string; step_index: number; group_id: string }>`
    update sequence_run_steps as run_step
    set status = ${status}, error_code = ${errorCode}, completed_at = ${completedAt}
    from sequence_runs as run
    where run_step.message_id = ${messageId}
      and run_step.run_id = run.id
      and run_step.status = 'queued'
    returning run_step.run_id, run_step.step_index, run.group_id
  `.execute(trx);
  const step = result.rows[0];
  if (!step) return;
  await advanceSequenceRun(
    trx,
    step.run_id,
    step.group_id,
    step.step_index,
    status,
    completedAt,
    errorCode,
  );
}

async function markScheduledStepComplete(
  trx: DbTransaction,
  step: DueStep,
  status: 'skipped' | 'failed',
  completedAt: Date,
  errorCode: string,
): Promise<void> {
  const updated = await trx
    .updateTable('sequence_run_steps')
    .set({ status, error_code: errorCode, completed_at: completedAt })
    .where('run_id', '=', step.run_id)
    .where('step_index', '=', step.step_index)
    .where('status', '=', 'scheduled')
    .returning('step_index')
    .executeTakeFirst();
  if (!updated) return;
  await advanceSequenceRun(
    trx,
    step.run_id,
    step.group_id,
    step.step_index,
    status,
    completedAt,
    errorCode,
  );
}

async function advanceSequenceRun(
  trx: DbTransaction,
  runId: string,
  groupId: string,
  completedStepIndex: number,
  status: 'sent' | 'skipped' | 'failed',
  completedAt: Date,
  errorCode: string | null,
): Promise<void> {
  if (status === 'failed') {
    await trx
      .updateTable('sequence_runs')
      .set({ status: 'failed', finished_at: completedAt })
      .where('id', '=', runId)
      .where('status', '=', 'running')
      .execute();
    await appendWsEvent(trx, 'sequence_run', {
      runId,
      groupId,
      status: 'failed',
      currentStepIndex: completedStepIndex,
      errorCode,
    });
    return;
  }

  const next = await sql<{ step_index: number; delay_ms: number }>`
    select run_step.step_index, sequence_step.delay_ms
    from sequence_run_steps as run_step
    join sequence_runs as run on run.id = run_step.run_id
    join sequence_steps as sequence_step
      on sequence_step.sequence_id = run.sequence_id
      and sequence_step.step_index = run_step.step_index
    where run_step.run_id = ${runId}
      and run_step.step_index > ${completedStepIndex}
      and run_step.status = 'scheduled'
    order by run_step.step_index
    limit 1
  `.execute(trx);
  const nextStep = next.rows[0];
  if (nextStep) {
    await trx
      .updateTable('sequence_run_steps')
      .set({ scheduled_at: new Date(completedAt.getTime() + nextStep.delay_ms) })
      .where('run_id', '=', runId)
      .where('step_index', '=', nextStep.step_index)
      .where('status', '=', 'scheduled')
      .execute();
    await appendWsEvent(trx, 'sequence_run', {
      runId,
      groupId,
      status: 'running',
      currentStepIndex: nextStep.step_index,
    });
    return;
  }

  await trx
    .updateTable('sequence_runs')
    .set({ status: 'succeeded', finished_at: completedAt })
    .where('id', '=', runId)
    .where('status', '=', 'running')
    .execute();
  await appendWsEvent(trx, 'sequence_run', {
    runId,
    groupId,
    status: 'succeeded',
    currentStepIndex: completedStepIndex,
  });
}

function renderTemplate(template: string, rawVars: unknown): string {
  const vars =
    typeof rawVars === 'object' && rawVars !== null ? (rawVars as Record<string, unknown>) : {};
  return template.replace(/\{([A-Za-z0-9_]+)\}/g, (_match, key: string) => {
    const value = vars[key];
    if (typeof value !== 'string') throw new Error(`Resolved sequence variable ${key} is missing`);
    return value;
  });
}

async function appendWsEvent(trx: DbTransaction, type: string, payload: unknown): Promise<void> {
  const sequence = await nextWsEventSequence(trx);
  await trx.insertInto('ws_events').values({ seq: sequence, type, payload }).execute();
  await sql`select pg_notify('ws_events', ${String(sequence)})`.execute(trx);
}
