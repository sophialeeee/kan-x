import { createHash, randomBytes } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest, preHandlerHookHandler } from 'fastify';
import { verify } from '@node-rs/argon2';
import { getDatabase, type Database } from '@platform/database';
import type { Transaction } from 'kysely';
import { z } from 'zod';
import { AppError } from './errors.js';
import type { AppConfig } from './config.js';

const LoginBodySchema = z.object({
  username: z.string().trim().min(1).max(128),
  password: z.string().min(1).max(1024),
});

export interface AuthenticatedUser {
  id: string;
  username: string;
  role: 'admin' | 'viewer';
  sessionId: string;
  tokenHash: string;
}

declare module 'fastify' {
  interface FastifyRequest {
    authUser: AuthenticatedUser | null;
  }

  interface FastifyInstance {
    authenticate: preHandlerHookHandler;
    requireAdmin: preHandlerHookHandler;
  }
}

const REFRESH_COOKIE = 'refresh_token';

function hashToken(token: string): string {
  return createHash('sha256').update(token).digest('hex');
}

function newToken(): string {
  return randomBytes(32).toString('base64url');
}

function requireTrustedOrigin(request: FastifyRequest, expectedOrigin: string): void {
  const origin = request.headers.origin;
  if (origin !== undefined && origin !== expectedOrigin) {
    throw new AppError('FORBIDDEN', 'Request origin is not allowed.', 403);
  }
}

function setRefreshCookie(reply: FastifyReply, token: string, config: AppConfig): void {
  reply.setCookie(REFRESH_COOKIE, token, {
    httpOnly: true,
    secure: config.NODE_ENV === 'production',
    sameSite: 'lax',
    path: '/api/auth',
    maxAge: config.REFRESH_TOKEN_TTL_DAYS * 24 * 60 * 60,
  });
}

function clearRefreshCookie(reply: FastifyReply, config: AppConfig): void {
  reply.clearCookie(REFRESH_COOKIE, {
    httpOnly: true,
    secure: config.NODE_ENV === 'production',
    sameSite: 'lax',
    path: '/api/auth',
  });
}

async function createAccessToken(
  trx: Transaction<Database>,
  userId: string,
  sessionId: string,
  config: AppConfig,
): Promise<string> {
  const token = newToken();
  await trx
    .insertInto('access_tokens')
    .values({
      token_hash: hashToken(token),
      user_id: userId,
      session_id: sessionId,
      expires_at: new Date(Date.now() + config.ACCESS_TOKEN_TTL_SECONDS * 1000),
      revoked_at: null,
    })
    .execute();
  return token;
}

export function registerAuth(app: FastifyInstance, config: AppConfig): void {
  const db = getDatabase();
  app.decorateRequest('authUser', null);

  app.decorate('authenticate', async (request: FastifyRequest, _reply: FastifyReply) => {
    const authorization = request.headers.authorization;
    const match = authorization?.match(/^Bearer ([A-Za-z0-9_-]{40,})$/);
    if (!match) throw new AppError('UNAUTHORIZED', 'A valid access token is required.', 401);

    const token = match[1];
    if (!token) throw new AppError('UNAUTHORIZED', 'A valid access token is required.', 401);
    const tokenHash = hashToken(token);
    const row = await db
      .selectFrom('access_tokens as token')
      .innerJoin('users as user', 'user.id', 'token.user_id')
      .innerJoin('auth_sessions as session', 'session.id', 'token.session_id')
      .select([
        'user.id as userId',
        'user.username as username',
        'user.role as role',
        'session.id as sessionId',
        'token.token_hash as tokenHash',
      ])
      .where('token.token_hash', '=', tokenHash)
      .where('token.revoked_at', 'is', null)
      .where('token.expires_at', '>', new Date())
      .where('session.revoked_at', 'is', null)
      .where('session.expires_at', '>', new Date())
      .executeTakeFirst();

    if (!row) throw new AppError('UNAUTHORIZED', 'Access token is invalid or expired.', 401);
    request.authUser = {
      id: row.userId,
      username: row.username,
      role: row.role as 'admin' | 'viewer',
      sessionId: row.sessionId,
      tokenHash: row.tokenHash,
    };
  });

  app.decorate('requireAdmin', async (request: FastifyRequest) => {
    if (request.authUser?.role !== 'admin') {
      throw new AppError('FORBIDDEN', 'Administrator role is required.', 403);
    }
  });

  app.post('/api/auth/login', async (request, reply) => {
    requireTrustedOrigin(request, config.WEB_ORIGIN);
    const body = LoginBodySchema.parse(request.body);
    const user = await db
      .selectFrom('users')
      .select(['id', 'username', 'password_hash', 'role'])
      .where('username', '=', body.username)
      .executeTakeFirst();

    const validPassword = user ? await verify(user.password_hash, body.password) : false;
    if (!user || !validPassword) {
      throw new AppError('UNAUTHORIZED', 'Username or password is incorrect.', 401);
    }

    const refreshToken = newToken();
    const sessionExpiresAt = new Date(Date.now() + config.REFRESH_TOKEN_TTL_DAYS * 86_400_000);
    const result = await db.transaction().execute(async (trx) => {
      const session = await trx
        .insertInto('auth_sessions')
        .values({ user_id: user.id, expires_at: sessionExpiresAt, revoked_at: null })
        .returning('id')
        .executeTakeFirstOrThrow();
      await trx
        .insertInto('refresh_tokens')
        .values({
          token_hash: hashToken(refreshToken),
          session_id: session.id,
          expires_at: sessionExpiresAt,
          used_at: null,
          replaced_by_hash: null,
        })
        .execute();
      const accessToken = await createAccessToken(trx, user.id, session.id, config);
      return { accessToken, sessionId: session.id };
    });

    setRefreshCookie(reply, refreshToken, config);
    return reply.code(200).send({
      accessToken: result.accessToken,
      tokenType: 'Bearer',
      expiresIn: config.ACCESS_TOKEN_TTL_SECONDS,
      user: { id: user.id, username: user.username, role: user.role },
    });
  });

  app.post('/api/auth/refresh', async (request, reply) => {
    requireTrustedOrigin(request, config.WEB_ORIGIN);
    const refreshToken = request.cookies[REFRESH_COOKIE];
    if (!refreshToken) throw new AppError('UNAUTHORIZED', 'Refresh token is missing.', 401);

    const currentHash = hashToken(refreshToken);
    const tokenRef = await db
      .selectFrom('refresh_tokens')
      .select('session_id')
      .where('token_hash', '=', currentHash)
      .executeTakeFirst();
    if (!tokenRef) throw new AppError('UNAUTHORIZED', 'Refresh token is invalid.', 401);

    const nextRefreshToken = newToken();
    const nextHash = hashToken(nextRefreshToken);
    const outcome = await db.transaction().execute(async (trx) => {
      const session = await trx
        .selectFrom('auth_sessions')
        .select(['id', 'user_id as userId', 'expires_at as expiresAt', 'revoked_at as revokedAt'])
        .where('id', '=', tokenRef.session_id)
        .forUpdate()
        .executeTakeFirst();
      if (!session || session.revokedAt || session.expiresAt <= new Date()) return null;

      const current = await trx
        .selectFrom('refresh_tokens')
        .select(['used_at as usedAt', 'expires_at as expiresAt'])
        .where('token_hash', '=', currentHash)
        .forUpdate()
        .executeTakeFirst();
      if (!current || current.expiresAt <= new Date()) return null;
      if (current.usedAt) {
        const now = new Date();
        await trx
          .updateTable('auth_sessions')
          .set({ revoked_at: now })
          .where('id', '=', session.id)
          .execute();
        await trx
          .updateTable('access_tokens')
          .set({ revoked_at: now })
          .where('session_id', '=', session.id)
          .execute();
        return { replayDetected: true as const };
      }

      const now = new Date();
      const expiresAt = new Date(Date.now() + config.REFRESH_TOKEN_TTL_DAYS * 86_400_000);
      await trx
        .updateTable('refresh_tokens')
        .set({ used_at: now, replaced_by_hash: nextHash })
        .where('token_hash', '=', currentHash)
        .execute();
      await trx
        .insertInto('refresh_tokens')
        .values({
          token_hash: nextHash,
          session_id: session.id,
          expires_at: expiresAt,
          used_at: null,
          replaced_by_hash: null,
        })
        .execute();
      await trx
        .updateTable('auth_sessions')
        .set({ expires_at: expiresAt })
        .where('id', '=', session.id)
        .execute();
      const accessToken = await createAccessToken(trx, session.userId, session.id, config);
      return { accessToken, expiresAt };
    });

    if (!outcome || 'replayDetected' in outcome) {
      clearRefreshCookie(reply, config);
      throw new AppError('UNAUTHORIZED', 'Refresh token is invalid or has been reused.', 401);
    }

    setRefreshCookie(reply, nextRefreshToken, config);
    return reply.send({
      accessToken: outcome.accessToken,
      tokenType: 'Bearer',
      expiresIn: config.ACCESS_TOKEN_TTL_SECONDS,
    });
  });

  app.post('/api/auth/logout', { preHandler: app.authenticate }, async (request, reply) => {
    const now = new Date();
    if (request.authUser) {
      await db.transaction().execute(async (trx) => {
        await trx
          .updateTable('auth_sessions')
          .set({ revoked_at: now })
          .where('id', '=', request.authUser!.sessionId)
          .execute();
        await trx
          .updateTable('access_tokens')
          .set({ revoked_at: now })
          .where('session_id', '=', request.authUser!.sessionId)
          .execute();
      });
    }
    clearRefreshCookie(reply, config);
    return reply.code(204).send();
  });

  app.get('/api/auth/me', { preHandler: app.authenticate }, async (request) => ({
    user: {
      id: request.authUser!.id,
      username: request.authUser!.username,
      role: request.authUser!.role,
    },
  }));
}
