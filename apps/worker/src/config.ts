import os from 'node:os';

export interface WorkerConfig {
  workerId: string;
  hostname: string;
  databaseUrl: string;
  redisUrl: string;
  concurrency: number;
  leaseDurationMs: number;
  heartbeatIntervalMs: number;
  reaperIntervalMs: number;
  fallbackPollIntervalMs: number;
  shutdownGraceMs: number;
  queues?: string[];
}

export function loadWorkerConfig(): WorkerConfig {
  const queuesRaw = process.env.WORKER_QUEUES?.trim();
  const queues = queuesRaw
    ? queuesRaw
        .split(',')
        .map((q) => q.trim())
        .filter(Boolean)
    : undefined;

  return {
    workerId: process.env.WORKER_ID ?? `worker-${process.pid}`,
    hostname: os.hostname(),
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgres://leaseflow:leaseflow@localhost:5432/leaseflow',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
    concurrency: Math.max(1, Number(process.env.WORKER_CONCURRENCY ?? 4)),
    leaseDurationMs: Math.max(500, Number(process.env.LEASE_DURATION_MS ?? 8000)),
    heartbeatIntervalMs: Math.max(
      200,
      Number(process.env.HEARTBEAT_INTERVAL_MS ?? 2000),
    ),
    reaperIntervalMs: Math.max(
      200,
      Number(process.env.REAPER_INTERVAL_MS ?? 1500),
    ),
    fallbackPollIntervalMs: Math.max(
      200,
      Number(process.env.FALLBACK_POLL_INTERVAL_MS ?? 2000),
    ),
    shutdownGraceMs: Math.max(
      500,
      Number(process.env.SHUTDOWN_GRACE_MS ?? 10000),
    ),
    queues,
  };
}
