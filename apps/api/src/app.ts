import Fastify, { type FastifyInstance } from 'fastify';
import { randomUUID } from 'node:crypto';
import cookie from '@fastify/cookie';
import cors from '@fastify/cors';
import { HealthResponseSchema } from '@platform/contracts';
import { getDatabase } from '@platform/database';
import { ZodError } from 'zod';
import { loadConfig, type AppConfig } from './config.js';
import { registerAccounts } from './accounts.js';
import { registerAuth } from './auth.js';
import { registerGroups } from './groups.js';
import { registerJobs } from './jobs.js';
import { registerMessages } from './messages.js';
import { registerRealtime } from './realtime.js';
import { registerAgents } from './agents.js';
import { registerSequences } from './sequences.js';
import { AppError } from './errors.js';

export function createApp(config: AppConfig = loadConfig()): FastifyInstance {
  const app = Fastify({
    logger: {
      level: config.NODE_ENV === 'development' ? 'debug' : 'info',
      redact: ['req.headers.authorization', 'req.headers.cookie', 'res.headers.set-cookie'],
    },
    requestIdHeader: 'x-request-id',
    genReqId: () => randomUUID(),
  });

  app.register(cors, {
    origin: config.WEB_ORIGIN,
    credentials: true,
    methods: ['GET', 'POST', 'PATCH', 'DELETE', 'OPTIONS'],
  });
  app.register(cookie);

  app.setErrorHandler((error, request, reply) => {
    if (error instanceof AppError) {
      return reply.code(error.statusCode).send({
        error: {
          code: error.code,
          message: error.message,
          requestId: request.id,
          ...errorDetails(error.details),
        },
      });
    }

    if (error instanceof ZodError) {
      return reply.code(400).send({
        error: {
          code: 'VALIDATION_ERROR',
          message: 'Request validation failed.',
          requestId: request.id,
          details: error.issues.map((issue) => ({ path: issue.path, message: issue.message })),
        },
      });
    }

    request.log.error({ err: error }, 'Unhandled request error');
    return reply.code(500).send({
      error: {
        code: 'INTERNAL_ERROR',
        message: 'An unexpected server error occurred.',
        requestId: request.id,
      },
    });
  });

  registerAuth(app, config);
  registerAccounts(app, config);
  registerGroups(app);
  registerJobs(app);
  registerMessages(app);
  registerAgents(app);
  registerSequences(app);
  registerRealtime(app, config);

  const healthHandler = async () => {
    let schemaVersion: string | null = null;
    let databaseAvailable = false;
    try {
      const db = getDatabase();
      const latest = await db
        .selectFrom('kysely_migration')
        .select('name')
        .orderBy('timestamp', 'desc')
        .limit(1)
        .executeTakeFirst();
      schemaVersion = latest?.name ?? null;
      databaseAvailable = true;
    } catch {
      databaseAvailable = false;
    }

    const result = HealthResponseSchema.parse({
      ok: databaseAvailable && Boolean(schemaVersion),
      schemaVersion,
    });
    return result;
  };
  app.get('/api/health', healthHandler);
  app.get('/health', healthHandler);

  return app;
}

function errorDetails(details: unknown): Record<string, unknown> {
  if (details === undefined) return {};
  if (typeof details === 'object' && details !== null && !Array.isArray(details)) {
    return details as Record<string, unknown>;
  }
  return { details };
}
