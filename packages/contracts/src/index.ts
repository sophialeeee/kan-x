import { z } from 'zod';

export const accountStatuses = [
  'idle',
  'online',
  'disconnected',
  'rate_limited',
  'suspended',
  'session_expired',
] as const;

export const AccountStatusSchema = z.enum(accountStatuses);
export type AccountStatus = z.infer<typeof AccountStatusSchema>;

export const accountStatusTransitions: Readonly<Record<AccountStatus, readonly AccountStatus[]>> = {
  idle: ['online', 'suspended', 'session_expired'],
  online: ['idle', 'rate_limited', 'disconnected', 'suspended', 'session_expired'],
  disconnected: ['idle', 'online', 'suspended', 'session_expired'],
  rate_limited: ['online', 'disconnected', 'suspended', 'session_expired'],
  suspended: [],
  session_expired: [],
};

export const UserRoleSchema = z.enum(['admin', 'viewer']);
export type UserRole = z.infer<typeof UserRoleSchema>;

export const ErrorCodeSchema = z.enum([
  'UNAUTHORIZED',
  'FORBIDDEN',
  'NOT_FOUND',
  'INVALID_INPUT',
  'VALIDATION_ERROR',
  'ILLEGAL_TRANSITION',
  'ACCOUNT_NOT_FOUND',
  'ACCOUNT_NOT_ONLINE',
  'ACCOUNT_NOT_IN_GROUP',
  'ACCOUNT_UNAVAILABLE',
  'SEQUENCE_ALREADY_RUNNING',
  'UNRESOLVED_PLACEHOLDER',
  'CAS_CONFLICT',
  'DATABASE_UNAVAILABLE',
  'DEPENDENCY_UNAVAILABLE',
  'INTERNAL_ERROR',
]);
export type ErrorCode = z.infer<typeof ErrorCodeSchema>;

export const ApiErrorSchema = z.object({
  error: z.object({
    code: ErrorCodeSchema,
    message: z.string(),
    requestId: z.string(),
    details: z.unknown().optional(),
  }),
});
export type ApiError = z.infer<typeof ApiErrorSchema>;

export const HealthResponseSchema = z.object({
  ok: z.boolean(),
  schemaVersion: z.string().nullable(),
});
export type HealthResponse = z.infer<typeof HealthResponseSchema>;

export const AccountSchema = z.object({
  id: z.string().uuid(),
  name: z.string(),
  status: AccountStatusSchema,
  platformUserId: z.string().nullable(),
  rateLimitedUntil: z.string().datetime().nullable(),
  updatedAt: z.string().datetime(),
  version: z.number().int().positive(),
});
export type Account = z.infer<typeof AccountSchema>;
