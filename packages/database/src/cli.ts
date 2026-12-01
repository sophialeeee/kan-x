import { hash } from '@node-rs/argon2';
import { Migrator } from 'kysely';
import { closeDatabase, getDatabase } from './index.js';
import { initialMigration } from './migrations/001_initial.js';
import { recoveryContractsMigration } from './migrations/002_recovery_contracts.js';
import { mediaStorageMigration } from './migrations/003_media_storage.js';

const db = getDatabase();

async function migrate(): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: {
      getMigrations: async () => ({
        '001_initial': initialMigration,
        '002_recovery_contracts': recoveryContractsMigration,
        '003_media_storage': mediaStorageMigration,
      }),
    },
  });

  const { error, results } = await migrator.migrateToLatest();
  for (const result of results ?? []) {
    console.info(`${result.status}: ${result.migrationName}`);
  }
  if (error) throw error;
}

async function seed(): Promise<void> {
  const users = [
    {
      username: process.env.ADMIN_USERNAME ?? 'admin',
      password: process.env.ADMIN_PASSWORD ?? 'admin',
      role: 'admin' as const,
    },
    {
      username: process.env.VIEWER_USERNAME ?? 'viewer',
      password: process.env.VIEWER_PASSWORD ?? 'viewer',
      role: 'viewer' as const,
    },
  ];

  await db.transaction().execute(async (trx) => {
    for (const user of users) {
      const passwordHash = await hash(user.password);
      await trx
        .insertInto('users')
        .values({ username: user.username, password_hash: passwordHash, role: user.role })
        .onConflict((conflict) =>
          conflict.column('username').doUpdateSet({ password_hash: passwordHash, role: user.role }),
        )
        .execute();
    }

    for (const name of ['Demo account 01', 'Demo account 02', 'Demo account 03']) {
      await trx
        .insertInto('accounts')
        .values({ name })
        .onConflict((conflict) => conflict.column('name').doNothing())
        .execute();
    }
  });

  console.info(`Seeded ${users.length} local users.`);
}

async function main(): Promise<void> {
  const command = process.argv[2];
  try {
    if (command === 'migrate') await migrate();
    else if (command === 'seed') await seed();
    else throw new Error('Usage: pnpm db:migrate | pnpm db:seed');
  } finally {
    await closeDatabase();
  }
}

void main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
