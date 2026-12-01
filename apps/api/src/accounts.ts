import { AccountStatusSchema, accountStatusTransitions } from '@platform/contracts';
import { getDatabase, nextWsEventSequence } from '@platform/database';
import { sql } from 'kysely';
import type { Transaction } from 'kysely';
import type { Database } from '@platform/database';
import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { AppError } from './errors.js';
import type { AppConfig } from './config.js';

const TransitionSchema = z.object({
  expectedFrom: AccountStatusSchema,
  to: AccountStatusSchema,
  rateLimitedUntil: z.string().datetime().optional(),
});

async function notifyLatestEvent(seq: string): Promise<void> {
  const db = getDatabase();
  await sql`select pg_notify('ws_events', ${String(seq)})`.execute(db);
}

export function registerAccounts(app: FastifyInstance, config: AppConfig): void {
  const db = getDatabase();

  app.get('/api/accounts', { preHandler: app.authenticate }, async () => {
    const rows = await db
      .selectFrom('accounts')
      .select(['id', 'status', 'platform_user_id', 'rate_limited_until'])
      .orderBy('created_at')
      .execute();

    return rows.map((row) => ({
      id: row.id,
      status: row.status,
      platformUserId: row.platform_user_id,
      rateLimitedUntil: row.rate_limited_until?.toISOString() ?? null,
    }));
  });

  app.post(
    '/api/accounts/:accountId/connect',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const { accountId } = z.object({ accountId: z.string().uuid() }).parse(request.params);
      const account = await db
        .selectFrom('accounts')
        .select(['id', 'status'])
        .where('id', '=', accountId)
        .executeTakeFirst();
      if (!account) throw new AppError('ACCOUNT_NOT_FOUND', 'Account was not found.', 404);
      if (account.status !== 'idle' && account.status !== 'disconnected') {
        throw new AppError(
          'ILLEGAL_TRANSITION',
          'Only idle or disconnected accounts can connect.',
          409,
        );
      }

      let platformUserId: string;
      try {
        const response = await fetch(`${config.GATEWAY_URL}/accounts/${account.id}/connect`, {
          method: 'POST',
          signal: AbortSignal.timeout(10_000),
        });
        if (!response.ok) {
          throw new AppError(
            'DEPENDENCY_UNAVAILABLE',
            'Gateway rejected the connect request.',
            502,
          );
        }
        const body = z.object({ platformUserId: z.string().min(1) }).parse(await response.json());
        platformUserId = body.platformUserId;
      } catch (error) {
        if (error instanceof AppError) throw error;
        throw new AppError(
          'DEPENDENCY_UNAVAILABLE',
          'Gateway connect request did not complete.',
          502,
        );
      }

      const result = await db.transaction().execute(async (trx) => {
        const row = await trx
          .updateTable('accounts')
          .set((eb) => ({
            status: 'online',
            platform_user_id: platformUserId,
            rate_limited_until: null,
            version: eb('version', '+', 1),
            updated_at: new Date(),
          }))
          .where('id', '=', account.id)
          .where('status', '=', account.status)
          .returning(['id', 'status', 'platform_user_id'])
          .executeTakeFirst();
        if (!row) throw new AppError('CAS_CONFLICT', 'Account status changed during connect.', 409);

        await trx
          .insertInto('account_transitions')
          .values({
            account_id: row.id,
            from_status: account.status,
            to_status: 'online',
            source: 'gateway_connect',
            actor_user_id: request.authUser!.id,
          })
          .execute();
        const seq = await appendEvent(trx, 'account_status_changed', {
          accountId: row.id,
          from: account.status,
          to: 'online',
        });
        return { row, seq };
      });

      await notifyLatestEvent(result.seq);
      return reply.send({ status: result.row.status, platformUserId: result.row.platform_user_id });
    },
  );

  app.post(
    '/api/accounts/:accountId/transition',
    { preHandler: [app.authenticate, app.requireAdmin] },
    async (request, reply) => {
      const { accountId } = z.object({ accountId: z.string().uuid() }).parse(request.params);
      const body = TransitionSchema.parse(request.body);
      const account = await db
        .selectFrom('accounts')
        .select(['id', 'status'])
        .where('id', '=', accountId)
        .executeTakeFirst();
      if (!account) throw new AppError('ACCOUNT_NOT_FOUND', 'Account was not found.', 404);
      if (
        account.status === body.to &&
        (body.to === 'suspended' || body.to === 'session_expired')
      ) {
        return reply.send({ status: account.status });
      }

      const allowed = accountStatusTransitions[body.expectedFrom];
      if (!allowed.includes(body.to)) {
        throw new AppError(
          'ILLEGAL_TRANSITION',
          'This account state transition is not allowed.',
          409,
        );
      }
      if (account.status !== body.expectedFrom) {
        throw new AppError('CAS_CONFLICT', 'Account status changed before this update.', 409);
      }
      if (body.to === 'rate_limited' && !body.rateLimitedUntil) {
        throw new AppError(
          'VALIDATION_ERROR',
          'rateLimitedUntil is required for rate_limited.',
          400,
        );
      }
      if (body.to === 'rate_limited' && new Date(body.rateLimitedUntil!) <= new Date()) {
        throw new AppError('VALIDATION_ERROR', 'rateLimitedUntil must be in the future.', 400);
      }

      let platformUserId: string | null = null;
      if (body.to === 'online') {
        try {
          const response = await fetch(`${config.GATEWAY_URL}/accounts/${account.id}/connect`, {
            method: 'POST',
            signal: AbortSignal.timeout(10_000),
          });
          if (!response.ok) {
            throw new AppError(
              'DEPENDENCY_UNAVAILABLE',
              'Gateway rejected the connect request.',
              502,
            );
          }
          platformUserId = z
            .object({ platformUserId: z.string().min(1) })
            .parse(await response.json()).platformUserId;
        } catch (error) {
          if (error instanceof AppError) throw error;
          throw new AppError(
            'DEPENDENCY_UNAVAILABLE',
            'Gateway connect request did not complete.',
            502,
          );
        }
      } else if (body.to === 'idle' || body.to === 'disconnected') {
        try {
          const response = await fetch(`${config.GATEWAY_URL}/accounts/${account.id}/disconnect`, {
            method: 'POST',
            signal: AbortSignal.timeout(10_000),
          });
          if (!response.ok) {
            throw new AppError(
              'DEPENDENCY_UNAVAILABLE',
              'Gateway rejected the disconnect request.',
              502,
            );
          }
        } catch (error) {
          if (error instanceof AppError) throw error;
          throw new AppError(
            'DEPENDENCY_UNAVAILABLE',
            'Gateway disconnect request did not complete.',
            502,
          );
        }
      }

      const result = await db.transaction().execute(async (trx) => {
        const now = new Date();
        const updated = await trx
          .updateTable('accounts')
          .set((eb) => ({
            status: body.to,
            rate_limited_until:
              body.to === 'rate_limited' ? new Date(body.rateLimitedUntil!) : null,
            ...(body.to === 'online' ? { platform_user_id: platformUserId } : {}),
            version: eb('version', '+', 1),
            updated_at: now,
          }))
          .where('id', '=', account.id)
          .where('status', '=', body.expectedFrom)
          .returning(['id', 'status'])
          .executeTakeFirst();
        if (!updated)
          throw new AppError('CAS_CONFLICT', 'Account status changed before this update.', 409);

        await trx
          .insertInto('account_transitions')
          .values({
            account_id: updated.id,
            from_status: body.expectedFrom,
            to_status: body.to,
            source: 'manual',
            actor_user_id: request.authUser!.id,
          })
          .execute();

        if (body.to === 'suspended' || body.to === 'session_expired') {
          const queued = await trx
            .selectFrom('messages')
            .select('id')
            .where('sender_account_id', '=', updated.id)
            .where('delivery_status', '=', 'queued')
            .execute();
          const messageIds = queued.map(({ id }) => id);
          if (messageIds.length > 0) {
            await trx
              .updateTable('messages')
              .set({
                delivery_status: 'cancelled',
                error_code: 'ACCOUNT_TERMINAL',
                updated_at: now,
              })
              .where('id', 'in', messageIds)
              .where('delivery_status', '=', 'queued')
              .execute();
            await trx
              .updateTable('sequence_run_steps')
              .set({ status: 'skipped', error_code: 'ACCOUNT_TERMINAL', completed_at: now })
              .where('message_id', 'in', messageIds)
              .where('status', 'in', ['scheduled', 'queued'])
              .execute();
          }
          await trx
            .updateTable('group_members')
            .set({ left_at: now })
            .where('account_id', '=', updated.id)
            .where('left_at', 'is', null)
            .execute();
        }

        const statusSeq = await appendEvent(trx, 'account_status_changed', {
          accountId: updated.id,
          from: body.expectedFrom,
          to: body.to,
          source: 'manual',
        });
        let lastSeq = statusSeq;
        if (body.to === 'suspended' || body.to === 'session_expired') {
          lastSeq = await appendEvent(trx, 'account_terminal', {
            accountId: updated.id,
            status: body.to,
          });
        }
        return { status: updated.status, seq: lastSeq };
      });

      await notifyLatestEvent(result.seq);
      return reply.send({ status: result.status });
    },
  );
}

async function appendEvent(
  trx: Transaction<Database>,
  type: string,
  payload: unknown,
): Promise<string> {
  const seq = await nextWsEventSequence(trx);
  await trx.insertInto('ws_events').values({ seq, type, payload }).execute();
  return seq;
}
