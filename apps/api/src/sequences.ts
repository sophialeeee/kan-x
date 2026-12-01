import type { FastifyInstance } from 'fastify';
import { sql } from 'kysely';
import { z } from 'zod';
import { getDatabase } from '@platform/database';
import { AppError } from './errors.js';

const VariableMapSchema = z.record(z.string().regex(/^[A-Za-z0-9_]+$/), z.string().max(1_000));

const SequenceDefinitionSchema = z
  .object({
    name: z.string().trim().min(1).max(120),
    steps: z
      .array(
        z.object({
          index: z.number().int().positive(),
          accountRole: z.enum(['admin', 'member']),
          text: z.string().trim().min(1).max(10_000),
          delaySeconds: z.number().int().min(0).max(86_400),
        }),
      )
      .min(1)
      .max(100),
  })
  .superRefine((definition, context) => {
    const indexes = definition.steps.map((step) => step.index).sort((a, b) => a - b);
    if (indexes.some((index, position) => index !== position + 1)) {
      context.addIssue({
        code: 'custom',
        path: ['steps'],
        message: 'Step indexes must be unique and start at 1 without gaps.',
      });
    }
  });

const SequenceRunInputSchema = z.object({
  sequenceId: z.string().uuid(),
  vars: VariableMapSchema.default({}),
  stepVars: z.record(z.string(), VariableMapSchema).default({}),
});

type SequenceStep = {
  index: number;
  accountRole: 'admin' | 'member';
  text: string;
  delaySeconds: number;
};
type ResolvedStep = SequenceStep & {
  renderedText: string;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
};

export function registerSequences(app: FastifyInstance): void {
  const db = getDatabase();

  app.get('/api/sequences', { preHandler: app.authenticate }, async () => {
    const result = await sql<{
      id: string;
      name: string;
      step_count: number;
      created_at: Date;
      updated_at: Date;
    }>`
      select sequence.id, sequence.name, count(step.id)::int as step_count,
        sequence.created_at, sequence.updated_at
      from sequences as sequence
      left join sequence_steps as step on step.sequence_id = sequence.id
      group by sequence.id
      order by sequence.created_at desc, sequence.id desc
    `.execute(db);
    return result.rows.map((sequence) => ({
      id: sequence.id,
      name: sequence.name,
      stepCount: sequence.step_count,
      createdAt: sequence.created_at.toISOString(),
      updatedAt: sequence.updated_at.toISOString(),
    }));
  });

  app.post(
    '/api/sequences',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const definition = SequenceDefinitionSchema.parse(request.body);
      const id = await db.transaction().execute(async (trx) => {
        const sequence = await sql<{ id: string }>`
        insert into sequences(name, created_by)
        values (${definition.name}, ${request.authUser!.id})
        returning id
      `.execute(trx);
        const sequenceId = sequence.rows[0]!.id;
        for (const step of definition.steps) {
          await sql`
          insert into sequence_steps(sequence_id, step_index, account_role, content_template, delay_ms)
          values (
            ${sequenceId}, ${step.index}, ${step.accountRole}, ${step.text},
            ${step.delaySeconds * 1_000}
          )
        `.execute(trx);
        }
        return sequenceId;
      });
      return reply.code(201).send({ id });
    },
  );

  app.post<{ Params: { groupId: string } }>(
    '/api/groups/:groupId/sequence-runs/preflight',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request) => {
      const groupId = z.string().uuid().parse(request.params.groupId);
      const input = SequenceRunInputSchema.parse(request.body);
      const group = await db
        .selectFrom('groups')
        .select(['id', 'status'])
        .where('id', '=', groupId)
        .executeTakeFirst();
      if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
      if (group.status !== 'active') {
        throw new AppError('ACCOUNT_UNAVAILABLE', 'Group is not available for sequence runs.', 409);
      }
      const steps = await loadSequenceSteps(input.sequenceId);
      const resolved = resolveSteps(steps, input.vars, input.stepVars);
      return { sequenceId: input.sequenceId, steps: toPreflightSteps(resolved) };
    },
  );

  app.post<{ Params: { groupId: string } }>(
    '/api/groups/:groupId/sequence-runs',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const groupId = z.string().uuid().parse(request.params.groupId);
      const input = SequenceRunInputSchema.parse(request.body);
      const steps = await loadSequenceSteps(input.sequenceId);
      const resolved = resolveSteps(steps, input.vars, input.stepVars);
      const startAt = new Date();

      try {
        const runId = await db.transaction().execute(async (trx) => {
          const group = await trx
            .selectFrom('groups')
            .select(['id', 'status'])
            .where('id', '=', groupId)
            .forUpdate()
            .executeTakeFirst();
          if (!group) throw new AppError('NOT_FOUND', 'Group was not found.', 404);
          if (group.status !== 'active') {
            throw new AppError(
              'ACCOUNT_UNAVAILABLE',
              'Group is not available for sequence runs.',
              409,
            );
          }

          const inserted = await sql<{ id: string }>`
            insert into sequence_runs(sequence_id, group_id, status, vars_snapshot)
            values (${input.sequenceId}, ${groupId}, 'running', ${JSON.stringify(input.vars)}::jsonb)
            returning id
          `.execute(trx);
          const id = inserted.rows[0]!.id;
          let plannedAt = startAt.getTime();
          for (const step of resolved) {
            plannedAt += step.delaySeconds * 1_000;
            await trx
              .insertInto('sequence_run_steps')
              .values({
                run_id: id,
                step_index: step.index,
                status: 'scheduled',
                scheduled_at: new Date(plannedAt),
                resolved_vars: step.resolvedVars,
                variable_sources: step.varSources,
                message_id: null,
                error_code: null,
                completed_at: null,
              })
              .execute();
            // Later dates are projections and are replaced when the preceding
            // step is actually emitted or skipped.
          }
          return id;
        });
        return reply.code(201).send({ runId });
      } catch (error) {
        if (isUniqueViolation(error)) {
          throw new AppError(
            'SEQUENCE_ALREADY_RUNNING',
            'A sequence is already running for this group.',
            409,
          );
        }
        throw error;
      }
    },
  );

  app.get<{ Params: { id: string } }>(
    '/api/sequence-runs/:id',
    { preHandler: app.authenticate },
    async (request) => {
      const runId = z.string().uuid().parse(request.params.id);
      const run = await sql<{ id: string; status: string; group_id: string }>`
        select id, status, group_id from sequence_runs where id = ${runId}
      `.execute(db);
      const runRow = run.rows[0];
      if (!runRow) throw new AppError('NOT_FOUND', 'Sequence run was not found.', 404);

      const result = await sql<{
        step_index: number;
        status: string;
        scheduled_at: Date;
        completed_at: Date | null;
        resolved_vars: Record<string, string>;
        variable_sources: Record<string, string>;
        client_msg_id: string | null;
        sent_at: Date | null;
        error_code: string | null;
      }>`
        select run_step.step_index, run_step.status, run_step.scheduled_at,
          run_step.completed_at, run_step.resolved_vars, run_step.variable_sources,
          message.client_msg_id, message.sent_at, run_step.error_code
        from sequence_run_steps as run_step
        left join messages as message on message.id = run_step.message_id
        where run_step.run_id = ${runId}
        order by run_step.step_index
      `.execute(db);
      const steps = result.rows;
      const currentStep = steps.find((step) => ['scheduled', 'queued'].includes(step.status));
      return {
        id: runRow.id,
        groupId: runRow.group_id,
        status: runRow.status === 'succeeded' ? 'finished' : runRow.status,
        currentStepIndex: currentStep?.step_index ?? steps.length,
        steps: steps.map((step) => ({
          index: step.step_index,
          status:
            step.status === 'scheduled'
              ? 'pending'
              : step.status === 'queued'
                ? 'accepted'
                : step.status,
          scheduledAt: step.scheduled_at.toISOString(),
          sentAt: step.sent_at?.toISOString() ?? null,
          clientMsgId: step.client_msg_id,
          resolvedVars: step.resolved_vars,
          varSources: step.variable_sources,
          errorCode: step.error_code,
        })),
      };
    },
  );
}

async function loadSequenceSteps(sequenceId: string): Promise<SequenceStep[]> {
  const result = await sql<{
    step_index: number;
    account_role: 'admin' | 'member';
    content_template: string;
    delay_ms: number;
  }>`
    select step_index, account_role, content_template, delay_ms
    from sequence_steps where sequence_id = ${sequenceId} order by step_index
  `.execute(getDatabase());
  if (result.rows.length === 0) throw new AppError('NOT_FOUND', 'Sequence was not found.', 404);
  return result.rows.map((step) => ({
    index: step.step_index,
    accountRole: step.account_role,
    text: step.content_template,
    delaySeconds: Math.floor(step.delay_ms / 1_000),
  }));
}

function resolveSteps(
  steps: SequenceStep[],
  defaults: Record<string, string>,
  stepVars: Record<string, Record<string, string>>,
): ResolvedStep[] {
  const knownIndexes = new Set(steps.map((step) => String(step.index)));
  for (const index of Object.keys(stepVars)) {
    if (!/^\d+$/.test(index) || !knownIndexes.has(index)) {
      throw new AppError('VALIDATION_ERROR', `stepVars contains unknown step ${index}.`, 400);
    }
  }

  return steps.map((step) => {
    const values: Record<string, string> = {};
    const sources: Record<string, string> = {};
    for (const [key, value] of Object.entries(defaults)) {
      if (value !== '') {
        values[key] = value;
        sources[key] = 'default';
      }
    }
    for (const [key, value] of Object.entries(stepVars[String(step.index)] ?? {})) {
      if (value !== '') {
        values[key] = value;
        sources[key] = `step:${step.index}`;
      }
    }
    let unresolved: string | undefined;
    const renderedText = step.text.replace(/\{([A-Za-z0-9_]+)\}/g, (_match, key: string) => {
      const value = values[key];
      if (value === undefined) unresolved = key;
      return value ?? '';
    });
    if (unresolved) {
      throw new AppError(
        'UNRESOLVED_PLACEHOLDER',
        `Step ${step.index} is missing variable ${unresolved}.`,
        422,
        { stepIndex: step.index, key: unresolved },
      );
    }
    return {
      ...step,
      renderedText,
      resolvedVars: { ...values },
      varSources: { ...sources },
    };
  });
}

function toPreflightSteps(steps: ResolvedStep[]) {
  return steps.map((step) => ({
    index: step.index,
    accountRole: step.accountRole,
    text: step.renderedText,
    delaySeconds: step.delaySeconds,
    resolvedVars: step.resolvedVars,
    varSources: step.varSources,
  }));
}

function isUniqueViolation(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === '23505';
}
