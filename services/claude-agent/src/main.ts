import { createClaudeAgentApp, readConfig } from './app.js';

const config = readConfig();
const app = createClaudeAgentApp(config);

try {
  await app.listen({ host: '0.0.0.0', port: config.port });
} catch (error) {
  app.log.error(error);
  process.exitCode = 1;
  await app.close();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void app.close());
}
