import { getDatabase } from '@platform/database';
import { sql } from 'kysely';
import { z } from 'zod';

const GroupJobPayloadSchema = z.object({
  creatorAccountId: z.string().uuid(),
  memberAccountIds: z.array(z.string().uuid()).min(1),
});
const LeaveAllPayloadSchema = z.object({
  groupId: z.string().uuid(),
  gatewayGroupId: z.string().min(1),
  members: z.array(
    z.object({
      accountId: z.string().uuid(),
      platformUserId: z.string().min(1),
      role: z.string(),
    }),
  ),
});

type GroupJobPayload = z.infer<typeof GroupJobPayloadSchema>;
type LeaveAllPayload = z.infer<typeof LeaveAllPayloadSchema>;
type JobStep = { status: string; result: unknown };
type InviteResult = { inviteLink: string; readyAfterMs: number };

class GroupJobError extends Error {
  constructor(
    readonly step: string,
    readonly code: string,
  ) {
    super(code);
  }
}

const db = getDatabase();
const gatewayUrl = process.env.GATEWAY_URL ?? 'http://localhost:4001';
const jobLeaseMs = 120_000;

export async function processOneGroupJob(workerId: string): Promise<void> {
  const job = await claimJob(workerId);
  if (!job) return;

  try {
    if (job.job_type === 'create_group') {
      await executeCreateGroup(job.id, GroupJobPayloadSchema.parse(job.payload));
    } else {
      const errors = await executeLeaveAll(job.id, LeaveAllPayloadSchema.parse(job.payload));
      await db
        .updateTable('jobs')
        .set({
          status: errors.length ? 'failed' : 'succeeded',
          errors: JSON.stringify(errors),
          lease_owner: null,
          lease_until: null,
          updated_at: new Date(),
        })
        .where('id', '=', job.id)
        .where('lease_owner', '=', workerId)
        .execute();
      return;
    }
    await db
      .updateTable('jobs')
      .set({ status: 'succeeded', lease_owner: null, lease_until: null, updated_at: new Date() })
      .where('id', '=', job.id)
      .where('lease_owner', '=', workerId)
      .execute();
  } catch (error) {
    const step = error instanceof GroupJobError ? error.step : 'create';
    const code = error instanceof GroupJobError ? error.code : 'INTERNAL_ERROR';
    const status = code === 'CREATE_RESULT_UNKNOWN' ? 'create_result_unknown' : 'failed';
    await db
      .updateTable('jobs')
      .set({
        status,
        errors: JSON.stringify([{ step, code }]),
        lease_owner: null,
        lease_until: null,
        updated_at: new Date(),
      })
      .where('id', '=', job.id)
      .where('lease_owner', '=', workerId)
      .execute();
    console.error({ jobId: job.id, step, code }, 'Group job failed');
  }
}

async function claimJob(
  workerId: string,
): Promise<{ id: string; job_type: string; payload: unknown } | null> {
  return db.transaction().execute(async (trx) => {
    const now = new Date();
    const job = await trx
      .selectFrom('jobs')
      .select(['id', 'job_type', 'payload'])
      .where('job_type', 'in', ['create_group', 'leave_all'])
      .where('status', 'in', ['queued', 'running'])
      .where((eb) => eb.or([eb('lease_until', 'is', null), eb('lease_until', '<=', now)]))
      .orderBy('created_at')
      .forUpdate()
      .skipLocked()
      .executeTakeFirst();
    if (!job) return null;

    await trx
      .updateTable('jobs')
      .set({
        status: 'running',
        lease_owner: workerId,
        lease_until: new Date(now.getTime() + jobLeaseMs),
        attempts: sql`attempts + 1`,
        updated_at: now,
      })
      .where('id', '=', job.id)
      .execute();
    return job;
  });
}

async function executeCreateGroup(jobId: string, payload: GroupJobPayload): Promise<void> {
  const createStep = await readStep(jobId, 1);
  let gatewayGroupId: string;
  if (createStep?.status === 'succeeded') {
    gatewayGroupId = resultObject<{ groupId: string }>(createStep.result).groupId;
  } else if (createStep?.status === 'started') {
    throw new GroupJobError('create', 'CREATE_RESULT_UNKNOWN');
  } else {
    await writeStep(jobId, 1, 'create', 'started');
    let response: Response;
    try {
      response = await fetch(`${gatewayUrl}/groups`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ creatorAccountId: payload.creatorAccountId }),
        signal: AbortSignal.timeout(10_000),
      });
    } catch {
      throw new GroupJobError('create', 'CREATE_RESULT_UNKNOWN');
    }
    if (!response.ok)
      throw new GroupJobError('create', await gatewayErrorCode(response, 'CREATE_FAILED'));
    const result = z.object({ groupId: z.string().min(1) }).safeParse(await response.json());
    if (!result.success) throw new GroupJobError('create', 'CREATE_RESULT_UNKNOWN');
    gatewayGroupId = result.data.groupId;
    await persistCreatedGroup(jobId, payload.creatorAccountId, gatewayGroupId);
  }

  const creator = await getAccount(payload.creatorAccountId);
  if (!creator) throw new GroupJobError('create', 'ACCOUNT_NOT_FOUND');
  const inviteLink = await ensureInvite(jobId, gatewayGroupId);

  for (let index = 0; index < payload.memberAccountIds.length; index += 1) {
    const accountId = payload.memberAccountIds[index]!;
    const account = await getAccount(accountId);
    if (!account?.platform_user_id)
      throw new GroupJobError(`join:${accountId}`, 'ACCOUNT_NOT_ONLINE');
    const stepIndex = 10 + index;
    const saved = await readStep(jobId, stepIndex);
    if (saved?.status === 'succeeded') continue;

    await writeStep(jobId, stepIndex, `join:${accountId}`, 'started');
    await joinAndConfirm(
      jobId,
      gatewayGroupId,
      inviteLink,
      accountId,
      account.platform_user_id,
      stepIndex,
    );
  }

  const promoteIndex = 100;
  const promoted = await readStep(jobId, promoteIndex);
  const firstMemberId = payload.memberAccountIds[0]!;
  if (promoted?.status !== 'succeeded') {
    await writeStep(jobId, promoteIndex, 'promote', 'started');
    const response = await requestGateway(`/groups/${encodeURIComponent(gatewayGroupId)}/promote`, {
      method: 'POST',
      body: JSON.stringify({ byAccountId: payload.creatorAccountId, accountId: firstMemberId }),
    });
    if (!response.ok) {
      const code = await gatewayErrorCode(response, 'PROMOTE_FAILED');
      if (code === 'NOT_MEMBER_YET') throw new GroupJobError('promote', 'NOT_MEMBER_YET');
      throw new GroupJobError('promote', code);
    }
    await db
      .updateTable('group_members')
      .set({ role: 'admin' })
      .where('group_id', '=', await getLocalGroupId(gatewayGroupId))
      .where('account_id', '=', firstMemberId)
      .execute();
    await writeStep(jobId, promoteIndex, 'promote', 'succeeded', { accountId: firstMemberId });
  }
}

async function executeLeaveAll(
  jobId: string,
  payload: LeaveAllPayload,
): Promise<Array<{ step: string; code: string }>> {
  const members = [...payload.members].sort((left, right) => {
    const leftIsCreator = left.role === 'creator';
    const rightIsCreator = right.role === 'creator';
    if (leftIsCreator !== rightIsCreator) return leftIsCreator ? 1 : -1;
    return left.accountId.localeCompare(right.accountId);
  });
  const errors: Array<{ step: string; code: string }> = [];
  const creator = members.find((member) => member.role === 'creator');
  const nonCreators = members.filter((member) => member.role !== 'creator');

  for (const [index, member] of nonCreators.entries()) {
    const error = await leaveOneMember(jobId, payload, member, 1_000 + index);
    if (error) errors.push(error);
  }

  if (creator && errors.length === 0) {
    const error = await leaveOneMember(jobId, payload, creator, 2_000);
    if (error) errors.push(error);
  }

  if (errors.length === 0) {
    await db.transaction().execute(async (trx) => {
      await trx
        .updateTable('group_members')
        .set({ left_at: new Date() })
        .where('group_id', '=', payload.groupId)
        .where('left_at', 'is', null)
        .execute();
      await trx
        .updateTable('groups')
        .set({ status: 'left', updated_at: new Date() })
        .where('id', '=', payload.groupId)
        .execute();
    });
  }
  return errors;
}

async function leaveOneMember(
  jobId: string,
  payload: LeaveAllPayload,
  member: LeaveAllPayload['members'][number],
  stepIndex: number,
): Promise<{ step: string; code: string } | null> {
  const step = `leave:${member.accountId}`;
  const saved = await readStep(jobId, stepIndex);
  if (saved?.status === 'succeeded') return null;

  try {
    let remoteMembers = await listGatewayMembers(payload.gatewayGroupId);
    if (remoteMembers.has(member.platformUserId)) {
      await writeStep(jobId, stepIndex, step, 'started', { platformUserId: member.platformUserId });
      const response = await requestGateway(
        `/groups/${encodeURIComponent(payload.gatewayGroupId)}/leave`,
        {
          method: 'POST',
          body: JSON.stringify({ accountId: member.accountId }),
        },
      );
      if (!response.ok) {
        const code = (await gatewayError(response)) || 'LEAVE_FAILED';
        remoteMembers = await listGatewayMembers(payload.gatewayGroupId);
        if (remoteMembers.has(member.platformUserId)) {
          await writeStep(jobId, stepIndex, step, 'failed', { code });
          return { step, code };
        }
      }
      remoteMembers = await listGatewayMembers(payload.gatewayGroupId);
      if (remoteMembers.has(member.platformUserId)) {
        await writeStep(jobId, stepIndex, step, 'failed', { code: 'LEAVE_NOT_CONFIRMED' });
        return { step, code: 'LEAVE_NOT_CONFIRMED' };
      }
    }

    await db.transaction().execute(async (trx) => {
      await trx
        .updateTable('group_members')
        .set({ left_at: new Date() })
        .where('group_id', '=', payload.groupId)
        .where('account_id', '=', member.accountId)
        .where('left_at', 'is', null)
        .execute();
      await sql`
        insert into job_steps(job_id, step_index, step_type, status, result, completed_at)
        values (
          ${jobId}, ${stepIndex}, ${step}, 'succeeded',
          ${JSON.stringify({ platformUserId: member.platformUserId })}::jsonb, now()
        )
        on conflict (job_id, step_index) do update set
          status = 'succeeded', result = excluded.result, error_code = null, completed_at = now()
      `.execute(trx);
    });
    return null;
  } catch (error) {
    const code = error instanceof GroupJobError ? error.code : 'LEAVE_FAILED';
    await writeStep(jobId, stepIndex, step, 'failed', { code });
    return { step, code };
  }
}

async function listGatewayMembers(gatewayGroupId: string): Promise<Set<string>> {
  const response = await requestGateway(`/groups/${encodeURIComponent(gatewayGroupId)}/members`, {
    method: 'GET',
  });
  if (!response.ok) throw new GroupJobError('gateway', 'MEMBER_LIST_FAILED');
  const result = z
    .array(z.object({ platformUserId: z.string().min(1) }))
    .safeParse(await response.json());
  if (!result.success) throw new GroupJobError('gateway', 'INVALID_MEMBER_LIST');
  return new Set(result.data.map((member) => member.platformUserId));
}

async function persistCreatedGroup(
  jobId: string,
  creatorAccountId: string,
  gatewayGroupId: string,
): Promise<void> {
  const creator = await getAccount(creatorAccountId);
  if (!creator?.platform_user_id) throw new GroupJobError('create', 'ACCOUNT_NOT_ONLINE');
  const creatorPlatformUserId = creator.platform_user_id;
  await db.transaction().execute(async (trx) => {
    const group = await trx
      .insertInto('groups')
      .values({
        gateway_group_id: gatewayGroupId,
        name: `Group ${gatewayGroupId.slice(-8)}`,
        creator_account_id: creatorAccountId,
        status: 'active',
        agent_enabled: false,
        auto_kick_enabled: false,
      })
      .onConflict((conflict) => conflict.column('gateway_group_id').doNothing())
      .returning('id')
      .executeTakeFirst();
    const localGroup =
      group ??
      (await trx
        .selectFrom('groups')
        .select('id')
        .where('gateway_group_id', '=', gatewayGroupId)
        .executeTakeFirstOrThrow());
    await trx
      .insertInto('group_members')
      .values({
        group_id: localGroup.id,
        account_id: creatorAccountId,
        platform_user_id: creatorPlatformUserId,
        role: 'creator',
        joined_at: new Date(),
        left_at: null,
      })
      .onConflict((conflict) =>
        conflict
          .columns(['group_id', 'platform_user_id'])
          .doUpdateSet({ left_at: null, role: 'creator' }),
      )
      .execute();
    await sql`
      insert into job_steps(job_id, step_index, step_type, status, result, completed_at)
      values (${jobId}, 1, 'create', 'succeeded', ${JSON.stringify({ groupId: gatewayGroupId })}::jsonb, now())
      on conflict (job_id, step_index) do update set
        status = 'succeeded', result = excluded.result, completed_at = now()
    `.execute(trx);
  });
}

async function ensureInvite(jobId: string, gatewayGroupId: string): Promise<string> {
  const saved = await readStep(jobId, 2);
  if (saved?.status === 'succeeded') {
    return resultObject<InviteResult>(saved.result).inviteLink;
  }
  await writeStep(jobId, 2, 'invite', 'started');
  const response = await requestGateway(`/groups/${encodeURIComponent(gatewayGroupId)}/invite`, {
    method: 'POST',
  });
  if (!response.ok)
    throw new GroupJobError('invite', await gatewayErrorCode(response, 'INVITE_FAILED'));
  const invite = z
    .object({ inviteLink: z.string().min(1), readyAfterMs: z.number().nonnegative() })
    .safeParse(await response.json());
  if (!invite.success) throw new GroupJobError('invite', 'INVALID_GATEWAY_RESPONSE');
  await writeStep(jobId, 2, 'invite', 'succeeded', invite.data);
  return invite.data.inviteLink;
}

async function joinAndConfirm(
  jobId: string,
  groupId: string,
  originalInviteLink: string,
  accountId: string,
  platformUserId: string,
  stepIndex: number,
): Promise<void> {
  let inviteLink = originalInviteLink;
  let refreshedExpiredInvite = false;
  for (let attempt = 0; attempt < 22; attempt += 1) {
    const response = await requestGateway(`/groups/${encodeURIComponent(groupId)}/join`, {
      method: 'POST',
      body: JSON.stringify({ accountId, inviteLink }),
    });
    if (
      response.status === 202 ||
      (response.status === 409 && (await gatewayError(response)) === 'ALREADY_MEMBER')
    ) {
      if (await waitForMember(groupId, platformUserId)) {
        await saveJoinedMember(jobId, stepIndex, groupId, accountId, platformUserId);
        return;
      }
      throw new GroupJobError(`join:${accountId}`, 'JOIN_TIMEOUT');
    }

    const code = await gatewayError(response);
    if (code === 'INVITE_NOT_READY') {
      const invite = await readStep(jobId, 2);
      const waitMs = resultObject<InviteResult>(invite?.result).readyAfterMs || 500;
      await delay(Math.max(100, Math.min(waitMs, 1_000)));
      continue;
    }
    if (code === 'INVITE_EXPIRED' && !refreshedExpiredInvite) {
      refreshedExpiredInvite = true;
      inviteLink = await refreshInvite(jobId, groupId);
      continue;
    }
    throw new GroupJobError(`join:${accountId}`, code || 'JOIN_FAILED');
  }
  throw new GroupJobError(`join:${accountId}`, 'JOIN_TIMEOUT');
}

async function refreshInvite(jobId: string, groupId: string): Promise<string> {
  const response = await requestGateway(`/groups/${encodeURIComponent(groupId)}/invite`, {
    method: 'POST',
  });
  if (!response.ok)
    throw new GroupJobError('invite', await gatewayErrorCode(response, 'INVITE_FAILED'));
  const invite = z
    .object({ inviteLink: z.string().min(1), readyAfterMs: z.number().nonnegative() })
    .parse(await response.json());
  await writeStep(jobId, 2, 'invite', 'succeeded', invite);
  return invite.inviteLink;
}

async function waitForMember(groupId: string, platformUserId: string): Promise<boolean> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const response = await requestGateway(`/groups/${encodeURIComponent(groupId)}/members`, {
      method: 'GET',
    });
    if (response.ok) {
      const members = z
        .array(z.object({ platformUserId: z.string() }))
        .safeParse(await response.json());
      if (
        members.success &&
        members.data.some((member) => member.platformUserId === platformUserId)
      )
        return true;
    }
    await delay(200);
  }
  return false;
}

async function saveJoinedMember(
  jobId: string,
  stepIndex: number,
  gatewayGroupId: string,
  accountId: string,
  platformUserId: string,
): Promise<void> {
  const groupId = await getLocalGroupId(gatewayGroupId);
  await db.transaction().execute(async (trx) => {
    await trx
      .insertInto('group_members')
      .values({
        group_id: groupId,
        account_id: accountId,
        platform_user_id: platformUserId,
        role: 'member',
        joined_at: new Date(),
        left_at: null,
      })
      .onConflict((conflict) =>
        conflict.columns(['group_id', 'platform_user_id']).doUpdateSet({ left_at: null }),
      )
      .execute();
    await sql`
      insert into job_steps(job_id, step_index, step_type, status, result, completed_at)
      values (${jobId}, ${stepIndex}, ${`join:${accountId}`}, 'succeeded', ${JSON.stringify({ platformUserId })}::jsonb, now())
      on conflict (job_id, step_index) do update set
        status = 'succeeded', result = excluded.result, completed_at = now()
    `.execute(trx);
  });
}

async function readStep(jobId: string, index: number): Promise<JobStep | undefined> {
  const result = await sql<JobStep>`
    select status, result from job_steps where job_id = ${jobId} and step_index = ${index}
  `.execute(db);
  return result.rows[0];
}

async function writeStep(
  jobId: string,
  index: number,
  type: string,
  status: string,
  result?: unknown,
): Promise<void> {
  await sql`
    insert into job_steps(job_id, step_index, step_type, status, result, started_at, completed_at)
    values (
      ${jobId}, ${index}, ${type}, ${status}, ${result === undefined ? null : JSON.stringify(result)}::jsonb,
      case when ${status} = 'started' then now() else null end,
      case when ${status} = 'succeeded' then now() else null end
    )
    on conflict (job_id, step_index) do update set
      status = excluded.status,
      result = coalesce(excluded.result, job_steps.result),
      completed_at = excluded.completed_at
  `.execute(db);
}

async function getAccount(
  accountId: string,
): Promise<{ platform_user_id: string | null } | undefined> {
  return db
    .selectFrom('accounts')
    .select('platform_user_id')
    .where('id', '=', accountId)
    .executeTakeFirst();
}

async function getLocalGroupId(gatewayGroupId: string): Promise<string> {
  const group = await db
    .selectFrom('groups')
    .select('id')
    .where('gateway_group_id', '=', gatewayGroupId)
    .executeTakeFirst();
  if (!group) throw new GroupJobError('create', 'LOCAL_GROUP_NOT_FOUND');
  return group.id;
}

async function requestGateway(path: string, init: RequestInit): Promise<Response> {
  try {
    return await fetch(`${gatewayUrl}${path}`, {
      ...init,
      headers: {
        ...(init.body === undefined ? {} : { 'content-type': 'application/json' }),
        ...init.headers,
      },
      signal: init.signal ?? AbortSignal.timeout(10_000),
    });
  } catch {
    throw new GroupJobError('gateway', 'DEPENDENCY_UNAVAILABLE');
  }
}

async function gatewayError(response: Response): Promise<string> {
  const payload = (await response.json().catch(() => null)) as { error?: { code?: string } } | null;
  return payload?.error?.code ?? '';
}

async function gatewayErrorCode(response: Response, fallback: string): Promise<string> {
  return (await gatewayError(response)) || fallback;
}

function resultObject<T>(value: unknown): T {
  if (typeof value === 'string') return JSON.parse(value) as T;
  return value as T;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
