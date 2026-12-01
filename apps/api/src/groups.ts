import type { FastifyInstance } from 'fastify';
import { sql } from 'kysely';
import { z } from 'zod';
import { getDatabase } from '@platform/database';
import { AppError } from './errors.js';

const CreateGroupSchema = z
  .object({
    creatorAccountId: z.string().uuid(),
    memberAccountIds: z.array(z.string().uuid()).min(1).max(100),
  })
  .superRefine((value, context) => {
    if (new Set(value.memberAccountIds).size !== value.memberAccountIds.length) {
      context.addIssue({
        code: 'custom',
        path: ['memberAccountIds'],
        message: 'Duplicate account.',
      });
    }
    if (value.memberAccountIds.includes(value.creatorAccountId)) {
      context.addIssue({
        code: 'custom',
        path: ['memberAccountIds'],
        message: 'Creator cannot join as a member.',
      });
    }
  });

const GroupSettingsSchema = z
  .object({ agentEnabled: z.boolean().optional(), autoKickEnabled: z.boolean().optional() })
  .refine((value) => Object.keys(value).length > 0, 'At least one setting is required.');

type GroupSummary = {
  id: string;
  gatewayGroupId: string | null;
  status: string;
  creatorAccountId: string | null;
  agentEnabled: boolean;
  autoKickEnabled: boolean;
  members: Array<{ accountId: string | null; platformUserId: string; role: string }>;
  activeSequenceRunId: string | null;
  activeAgentRunId: string | null;
};

export function registerGroups(app: FastifyInstance): void {
  const db = getDatabase();

  app.post(
    '/api/groups',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const body = CreateGroupSchema.parse(request.body);
      const requiredIds = [body.creatorAccountId, ...body.memberAccountIds];
      const accounts = await db
        .selectFrom('accounts')
        .select(['id', 'status', 'platform_user_id'])
        .where('id', 'in', requiredIds)
        .execute();
      const byId = new Map(accounts.map((account) => [account.id, account]));
      if (requiredIds.some((id) => !byId.has(id))) {
        throw new AppError('ACCOUNT_NOT_FOUND', 'One or more accounts were not found.', 404);
      }
      if (
        requiredIds.some((id) => {
          const account = byId.get(id);
          return account?.status !== 'online' || !account.platform_user_id;
        })
      ) {
        throw new AppError('ACCOUNT_NOT_ONLINE', 'All group accounts must be online.', 422);
      }

      const job = await db
        .insertInto('jobs')
        .values({
          job_type: 'create_group',
          payload: JSON.stringify(body),
          status: 'queued',
          errors: JSON.stringify([]),
        })
        .returning('id')
        .executeTakeFirstOrThrow();
      return reply.code(202).send({ jobId: job.id });
    },
  );

  app.post<{ Params: { id: string } }>(
    '/api/groups/:id/leave-all',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const group = await db
        .selectFrom('groups')
        .select(['id', 'gateway_group_id', 'status'])
        .where('id', '=', groupId)
        .executeTakeFirst();
      if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
      if (!group.gateway_group_id || group.status === 'left') {
        throw new AppError('INVALID_INPUT', 'Group has no active gateway membership.', 409);
      }

      const members = await db
        .selectFrom('group_members')
        .select(['account_id', 'platform_user_id', 'role'])
        .where('group_id', '=', groupId)
        .where('left_at', 'is', null)
        .where('account_id', 'is not', null)
        .orderBy('role')
        .orderBy('account_id')
        .execute();
      const job = await db
        .insertInto('jobs')
        .values({
          job_type: 'leave_all',
          payload: JSON.stringify({
            groupId,
            gatewayGroupId: group.gateway_group_id,
            members: members.map((member) => ({
              accountId: member.account_id,
              platformUserId: member.platform_user_id,
              role: member.role,
            })),
          }),
          status: 'queued',
          errors: JSON.stringify([]),
        })
        .returning('id')
        .executeTakeFirstOrThrow();
      return reply.code(202).send({ jobId: job.id });
    },
  );

  app.get('/api/groups', { preHandler: app.authenticate }, async () => listGroups());

  app.get<{ Params: { id: string } }>(
    '/api/groups/:id',
    { preHandler: app.authenticate },
    async (request) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const groups = await listGroups(groupId);
      const group = groups[0];
      if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
      return group;
    },
  );

  app.patch<{ Params: { id: string } }>(
    '/api/groups/:id',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request) => {
      const groupId = z.string().uuid().parse(request.params.id);
      const body = GroupSettingsSchema.parse(request.body);
      const updates = {
        ...(body.agentEnabled === undefined ? {} : { agent_enabled: body.agentEnabled }),
        ...(body.autoKickEnabled === undefined ? {} : { auto_kick_enabled: body.autoKickEnabled }),
        updated_at: new Date(),
      };
      const updated = await db
        .updateTable('groups')
        .set(updates)
        .where('id', '=', groupId)
        .returning('id')
        .executeTakeFirst();
      if (!updated) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
      return { ok: true };
    },
  );

  async function listGroups(onlyId?: string): Promise<GroupSummary[]> {
    let query = db.selectFrom('groups').selectAll().orderBy('created_at', 'desc');
    if (onlyId) query = query.where('id', '=', onlyId);
    const rows = await query.execute();
    if (rows.length === 0) return [];
    const groupIds = rows.map((group) => group.id);
    const [members, activeAgents, activeSequences] = await Promise.all([
      db
        .selectFrom('group_members')
        .select(['group_id', 'account_id', 'platform_user_id', 'role'])
        .where('group_id', 'in', groupIds)
        .where('left_at', 'is', null)
        .orderBy('joined_at')
        .execute(),
      sql<{ group_id: string; id: string }>`
        select group_id, id from agent_runs where group_id = any(${groupIds}) and status = 'running'
      `.execute(db),
      sql<{ group_id: string; id: string }>`
        select group_id, id from sequence_runs where group_id = any(${groupIds}) and status = 'running'
      `.execute(db),
    ]);
    const membersByGroup = new Map<string, GroupSummary['members']>();
    for (const member of members) {
      const list = membersByGroup.get(member.group_id) ?? [];
      list.push({
        accountId: member.account_id,
        platformUserId: member.platform_user_id,
        role: member.role,
      });
      membersByGroup.set(member.group_id, list);
    }
    const agentByGroup = new Map(activeAgents.rows.map((run) => [run.group_id, run.id]));
    const sequenceByGroup = new Map(activeSequences.rows.map((run) => [run.group_id, run.id]));
    return rows.map((group) => ({
      id: group.id,
      gatewayGroupId: group.gateway_group_id,
      status: group.status,
      creatorAccountId: group.creator_account_id,
      agentEnabled: group.agent_enabled,
      autoKickEnabled: group.auto_kick_enabled,
      members: membersByGroup.get(group.id) ?? [],
      activeSequenceRunId: sequenceByGroup.get(group.id) ?? null,
      activeAgentRunId: agentByGroup.get(group.id) ?? null,
    }));
  }
}
