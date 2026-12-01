import { closeDatabase, CURRENT_SCHEMA_VERSION, getDatabase } from '@platform/database';
import { createApp } from './app.js';
import { loadConfig } from './config.js';

const config = loadConfig();
const app = createApp(config);

try {
  const db = getDatabase();
  const latest = await db
    .selectFrom('kysely_migration')
    .select('name')
    .orderBy('timestamp', 'desc')
    .limit(1)
    .executeTakeFirst();
  if (latest?.name !== CURRENT_SCHEMA_VERSION) {
    throw new Error(
      `Database schema is not current. Expected ${CURRENT_SCHEMA_VERSION}, found ${latest?.name ?? 'none'}.`,
    );
  }

  await app.listen({ host: '0.0.0.0', port: config.PORT });
  app.log.info({ port: config.PORT }, 'API server listening');
} catch (error) {
  app.log.error(error);
  process.exitCode = 1;
  await closeDatabase();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    void app.close().finally(closeDatabase);
  });
}
