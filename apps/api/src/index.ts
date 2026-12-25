import {
  createLogger,
  createPool,
  RedisCoordinator,
  runMigrations,
} from '@leaseflow/shared';
import { loadApiConfig } from './config.js';
import { buildServer } from './server.js';

async function main() {
  const config = loadApiConfig();
  const logger = createLogger('leaseflow-api');
  const pool = createPool(config.databaseUrl);
  const redis = new RedisCoordinator({ redisUrl: config.redisUrl, logger });

  const applied = await runMigrations(pool);
  logger.info({ applied }, 'PostgreSQL migrations verified');

  await redis.startSubscriptions();

  const app = await buildServer({ pool, redis, enableLogger: true });

  const shutdown = async (signal: string) => {
    logger.info({ signal }, 'Shutting down API server');
    await app.close();
    await redis.close();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await app.listen({ port: config.port, host: config.host });
  logger.info({ port: config.port, host: config.host }, 'LeaseFlow API listening');
}

main().catch((err) => {
  console.error('Fatal API startup error:', err);
  process.exit(1);
});
