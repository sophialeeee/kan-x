import type { FastifyInstance } from 'fastify';
import { sql } from 'kysely';
import { z } from 'zod';
import { getDatabase } from '@platform/database';
import { AppError } from './errors.js';

export function registerAgents(app: FastifyInstance): void {
  const db = getDatabase();

  app.get<{ Params: { id: string } }>(
    '/api/agent-runs/:id',
    { preHandler: app.authenticate },
    async (request) => {
      const runId = z.string().uuid().parse(request.params.id);
      const result = await sql<{
        id: string;
        run_id: string;
        group_id: string;
        status: string;
        finish_reason: string | null;
        summary: string | null;
        trigger_message_ids: string[];
        active_ms: number;
        protocol_error_count: number;
        step_count: number;
        started_at: Date;
        finished_at: Date | null;
      }>`
        select id, run_id, group_id, status, finish_reason, summary,
          trigger_message_ids, active_ms, protocol_error_count, step_count,
          started_at, finished_at
        from agent_runs where id = ${runId}
      `.execute(db);
      const run = result.rows[0];
      if (!run) throw new AppError('NOT_FOUND', 'Agent run was not found.', 404);

      const steps = await sql<{
        id: string;
        turn_no: number;
        tool_use_id: string | null;
        step_type: string;
        tool_name: string | null;
        input: unknown;
        result: unknown;
        audit_decision: string | null;
        error_code: string | null;
        truncated: boolean;
        raw_response: string | null;
        created_at: Date;
      }>`
        select id, turn_no, tool_use_id, step_type, tool_name, input, result,
          audit_decision, error_code, truncated, raw_response, created_at
        from agent_steps where agent_run_id = ${run.id}
        order by turn_no asc
      `.execute(db);

      const endReason = mapFinishReason(run.finish_reason);
      return {
        id: run.id,
        runId: run.run_id,
        groupId: run.group_id,
        status: mapRunStatus(run.status),
        finishReason: endReason,
        endReason,
        summary: run.summary,
        triggerMessageIds: run.trigger_message_ids,
        activeMs: run.active_ms,
        protocolErrorCount: run.protocol_error_count,
        stepCount: run.step_count,
        startedAt: run.started_at.toISOString(),
        finishedAt: run.finished_at?.toISOString() ?? null,
        steps: steps.rows.map((step) => ({
          id: step.id,
          turnNo: step.turn_no,
          type: mapStepType(step.step_type),
          kind: mapStepType(step.step_type),
          toolUseId: step.tool_use_id,
          toolName: step.tool_name,
          name: step.tool_name,
          input: step.input,
          result: step.result,
          resultSummary: JSON.stringify(step.result ?? '').slice(0, 200),
          auditDecision: step.audit_decision,
          auditVerdict: step.audit_decision,
          errorCode: step.error_code,
          isError: step.error_code !== null,
          truncated: step.truncated,
          rawResponse: step.raw_response,
          createdAt: step.created_at.toISOString(),
        })),
      };
    },
  );

  app.get<{ Params: { groupId: string }; Querystring: { limit?: string } }>(
    '/api/groups/:groupId/agent-runs',
    { preHandler: app.authenticate },
    async (request) => {
      const groupId = z.string().uuid().parse(request.params.groupId);
      const { limit } = z
        .object({ limit: z.coerce.number().int().min(1).max(50).default(20) })
        .parse(request.query);
      const runs = await sql<{
        id: string;
        run_id: string;
        status: string;
        finish_reason: string | null;
        summary: string | null;
        step_count: number;
        started_at: Date;
        finished_at: Date | null;
      }>`
        select id, run_id, status, finish_reason, summary, step_count, started_at, finished_at
        from agent_runs where group_id = ${groupId}
        order by started_at desc, id desc limit ${limit}
      `.execute(db);
      return runs.rows.map((run) => ({
        id: run.id,
        runId: run.run_id,
        status: mapRunStatus(run.status),
        finishReason: mapFinishReason(run.finish_reason),
        endReason: mapFinishReason(run.finish_reason),
        summary: run.summary,
        stepCount: run.step_count,
        startedAt: run.started_at.toISOString(),
        finishedAt: run.finished_at?.toISOString() ?? null,
      }));
    },
  );
}

function mapRunStatus(status: string): string {
  return status === 'succeeded' ? 'finished' : status;
}

function mapFinishReason(reason: string | null): string | null {
  if (!reason) return null;
  if (['agent_finish', 'end_turn', 'final'].includes(reason)) return 'final';
  if (['step_limit', 'active_budget_exceeded', 'wall_clock', 'budget_exhausted'].includes(reason)) {
    return 'budget_exhausted';
  }
  if (['audit_unavailable', 'audit_blocked'].includes(reason)) return 'audit_blocked';
  if (['group_unavailable', 'cancelled'].includes(reason)) return 'cancelled';
  if (['protocol_errors', 'BAD_JSON', 'INVALID_RESPONSE', 'TURN_TIMEOUT'].includes(reason)) {
    return 'protocol_errors';
  }
  return reason;
}

function mapStepType(type: string): string {
  if (type === 'tool') return 'tool_use';
  if (type === 'text') return 'final';
  return 'protocol_error';
}
