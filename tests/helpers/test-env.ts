import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import EmbeddedPostgres from 'embedded-postgres';
import { Redis } from 'ioredis';
import RedisMock from 'ioredis-mock';
import type { Pool } from 'pg';
import {
  createPool,
  RedisCoordinator,
  runMigrations,
  type RedisClientLike,
} from '@leaseflow/shared';

export interface TestDbHarness {
  pool: Pool;
  databaseUrl: string;
  stop: () => Promise<void>;
  reset: () => Promise<void>;
}

async function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.unref();
    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') {
        server.close(() => reject(new Error('Unable to allocate free TCP port')));
        return;
      }
      const { port } = addr;
      server.close(() => resolve(port));
    });
  });
}

export async function startTestDatabase(): Promise<TestDbHarness> {
  const externalUrl = process.env.TEST_DATABASE_URL ?? process.env.DATABASE_URL;
  if (externalUrl) {
    const pool = createPool(externalUrl, 20);
    await runMigrations(pool);
    return {
      pool,
      databaseUrl: externalUrl,
      reset: async () => {
        await pool.query(
          'TRUNCATE queue_policies, job_dependencies, job_events, jobs, dags, workers RESTART IDENTITY CASCADE;',
        );
      },
      stop: async () => {
        await pool.end();
      },
    };
  }

  const port = await getFreePort();
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'leaseflow-pg-'));
  const pgInstance = new EmbeddedPostgres({
    databaseDir: dataDir,
    user: 'leaseflow',
    password: 'leaseflow',
    port,
    persistent: false,
  });

  await pgInstance.initialise();
  await pgInstance.start();
  await pgInstance.createDatabase('leaseflow');

  const databaseUrl = `postgres://leaseflow:leaseflow@127.0.0.1:${port}/leaseflow`;
  const pool = createPool(databaseUrl, 20);
  await runMigrations(pool);

  return {
    pool,
    databaseUrl,
    reset: async () => {
      await pool.query(
        'TRUNCATE queue_policies, job_dependencies, job_events, jobs, dags, workers RESTART IDENTITY CASCADE;',
      );
    },
    stop: async () => {
      await pool.end();
      await pgInstance.stop();
      fs.rmSync(dataDir, { recursive: true, force: true });
    },
  };
}

export function createTestRedisCoordinator(): {
  coordinator: RedisCoordinator;
  rawPub: RedisClientLike;
  close: () => Promise<void>;
} {
  const externalRedis = process.env.TEST_REDIS_URL ?? process.env.REDIS_URL;
  if (externalRedis) {
    const pub = new Redis(externalRedis);
    const sub = pub.duplicate();
    const coordinator = new RedisCoordinator({ pubClient: pub, subClient: sub });
    return {
      coordinator,
      rawPub: pub,
      close: async () => {
        await coordinator.close();
        await Promise.allSettled([pub.quit(), sub.quit()]);
      },
    };
  }

  const MockCtor = RedisMock as unknown as new () => Redis;
  const pub = new MockCtor();
  const sub = pub.duplicate();
  const coordinator = new RedisCoordinator({ pubClient: pub, subClient: sub });

  return {
    coordinator,
    rawPub: pub,
    close: async () => {
      await coordinator.close();
      await Promise.allSettled([pub.quit(), sub.quit()]);
    },
  };
}
