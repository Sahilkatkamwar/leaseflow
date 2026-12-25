import {
  createLogger,
  createPool,
  RedisCoordinator,
  runMigrations,
} from '@leaseflow/shared';
import { loadWorkerConfig } from './config.js';
import { LeaseFlowWorker } from './worker.js';

export { LeaseFlowWorker } from './worker.js';
export { HandlerRegistry } from './handlers.js';
export { WorkerRepository } from './repository.js';

async function main() {
  const config = loadWorkerConfig();
  const logger = createLogger(`leaseflow-worker:${config.workerId}`);
  const pool = createPool(config.databaseUrl);
  const redis = new RedisCoordinator({ redisUrl: config.redisUrl, logger });

  await runMigrations(pool);
  await redis.startSubscriptions();

  const worker = new LeaseFlowWorker({
    workerId: config.workerId,
    hostname: config.hostname,
    pool,
    redis,
    concurrency: config.concurrency,
    leaseDurationMs: config.leaseDurationMs,
    heartbeatIntervalMs: config.heartbeatIntervalMs,
    reaperIntervalMs: config.reaperIntervalMs,
    fallbackPollIntervalMs: config.fallbackPollIntervalMs,
    shutdownGraceMs: config.shutdownGraceMs,
    queues: config.queues,
    logger,
  });

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logger.info({ signal, workerId: config.workerId }, 'Received shutdown signal');
    await worker.stop({ graceful: true });
    await redis.close();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await worker.start();
}

const isEntrypoint =
  process.argv[1] &&
  (process.argv[1].endsWith('index.ts') || process.argv[1].endsWith('index.js'));

if (isEntrypoint) {
  main().catch((err) => {
    console.error('Fatal worker startup error:', err);
    process.exit(1);
  });
}
