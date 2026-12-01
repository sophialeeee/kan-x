import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { getDatabase } from '@platform/database';
import { AppError } from './errors.js';

type JobError = { step: string; code: string };

export function registerJobs(app: FastifyInstance): void {
  const db = getDatabase();

  app.get<{ Params: { jobId: string } }>(
    '/api/jobs/:jobId',
    { preHandler: app.authenticate },
    async (request) => {
      const jobId = z.string().uuid().parse(request.params.jobId);
      const job = await db
        .selectFrom('jobs')
        .select(['status', 'errors'])
        .where('id', '=', jobId)
        .executeTakeFirst();
      if (!job) throw new AppError('NOT_FOUND', 'Job was not found.', 404);
      const errors = Array.isArray(job.errors) ? (job.errors as JobError[]) : [];
      return {
        status:
          job.status === 'succeeded'
            ? 'finished'
            : ['failed', 'create_result_unknown', 'cancelled'].includes(job.status)
              ? 'failed'
              : 'running',
        errors,
      };
    },
  );
}
