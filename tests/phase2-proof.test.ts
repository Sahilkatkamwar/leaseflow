import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  DagValidationError,
  RedisSlidingWindowRateLimiter,
  validateAndToposortDag,
} from '@leaseflow/shared';
import { buildServer } from '../apps/api/src/server.js';
import { LeaseFlowWorker } from '../apps/worker/src/worker.js';
import {
  createTestRedisCoordinator,
  startTestDatabase,
  type TestDbHarness,
} from './helpers/test-env.js';

async function waitFor(
  predicate: () => Promise<boolean>,
  timeoutMs = 12_000,
  intervalMs = 50,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe('LeaseFlow Phase 2 — DAGs, Redis Rate Limiter & Chaos Playground', () => {
  let db: TestDbHarness;

  beforeAll(async () => {
    db = await startTestDatabase();
  });

  afterAll(async () => {
    await db.stop();
  });

  beforeEach(async () => {
    await db.pool.query(
      'TRUNCATE queue_policies, job_dependencies, job_events, jobs, dags, workers RESTART IDENTITY CASCADE;',
    );
  });

  it('validates topological order and rejects DAG cycles via Kahn algorithm', async () => {
    const valid = validateAndToposortDag([
      { key: 'a', type: 'noop' },
      { key: 'b', type: 'noop', dependsOn: ['a'] },
      { key: 'c', type: 'noop', dependsOn: ['a'] },
      { key: 'd', type: 'noop', dependsOn: ['b', 'c'] },
    ]);
    expect(valid.order[0]).toBe('a');
    expect(valid.order[valid.order.length - 1]).toBe('d');
    expect(valid.depth.get('d')).toBe(2);

    expect(() =>
      validateAndToposortDag([
        { key: 'a', type: 'noop', dependsOn: ['b'] },
        { key: 'b', type: 'noop', dependsOn: ['a'] },
      ]),
    ).toThrow(DagValidationError);

    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    try {
      const cycleRes = await app.inject({
        method: 'POST',
        url: '/api/dags',
        payload: {
          name: 'Cycle Pipeline',
          nodes: [
            { key: 'n1', type: 'noop', dependsOn: ['n3'] },
            { key: 'n2', type: 'noop', dependsOn: ['n1'] },
            { key: 'n3', type: 'noop', dependsOn: ['n2'] },
          ],
        },
      });
      expect(cycleRes.statusCode).toBe(400);
      expect((cycleRes.json() as { error: string }).error).toBe(
        'VALIDATION_ERROR',
      );
    } finally {
      await app.close();
      await redisEnv.close();
    }
  });

  it('executes diamond DAG dependencies strictly in topological order across concurrent workers', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const executionOrder: string[] = [];
    const workers = ['worker-1', 'worker-2', 'worker-3'].map((id) => {
      const w = new LeaseFlowWorker({
        workerId: id,
        pool: db.pool,
        redis: redisEnv.coordinator,
        concurrency: 2,
        leaseDurationMs: 4000,
        heartbeatIntervalMs: 800,
        reaperIntervalMs: 800,
        fallbackPollIntervalMs: 150,
      });
      w.registerHandler('dag.step', async (job) => {
        await new Promise((r) => setTimeout(r, Number(job.payload.delayMs ?? 30)));
        executionOrder.push(job.dagNodeKey ?? job.type);
        return { key: job.dagNodeKey, by: id };
      });
      return w;
    });

    try {
      const dagRes = await app.inject({
        method: 'POST',
        url: '/api/dags',
        payload: {
          name: 'Diamond ETL',
          nodes: [
            { key: 'extract', type: 'dag.step', payload: { delayMs: 40 } },
            {
              key: 'transform_users',
              type: 'dag.step',
              dependsOn: ['extract'],
              payload: { delayMs: 70 },
            },
            {
              key: 'transform_orders',
              type: 'dag.step',
              dependsOn: ['extract'],
              payload: { delayMs: 90 },
            },
            {
              key: 'load_warehouse',
              type: 'dag.step',
              dependsOn: ['transform_users', 'transform_orders'],
              payload: { delayMs: 30 },
            },
          ],
        },
      });
      expect(dagRes.statusCode).toBe(201);
      const { dag } = dagRes.json() as { dag: { id: string } };

      await Promise.all(workers.map((w) => w.start()));

      await waitFor(async () => {
        const res = await app.inject({
          method: 'GET',
          url: `/api/dags/${dag.id}`,
        });
        const body = res.json() as {
          dag: { status: string; completedNodes: number };
        };
        return body.dag.status === 'completed' && body.dag.completedNodes === 4;
      }, 10_000);

      expect(executionOrder[0]).toBe('extract');
      expect(executionOrder[executionOrder.length - 1]).toBe('load_warehouse');
      expect(new Set(executionOrder.slice(1, 3))).toEqual(
        new Set(['transform_users', 'transform_orders']),
      );
    } finally {
      await Promise.all(workers.map((w) => w.stop({ graceful: true })));
      await app.close();
      await redisEnv.close();
    }
  });

  it('cascades DAG failure to waiting descendants when an upstream job exhausts retries into DLQ', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const worker = new LeaseFlowWorker({
      workerId: 'worker-dag-fail',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 2,
      leaseDurationMs: 4000,
      heartbeatIntervalMs: 800,
      reaperIntervalMs: 800,
      fallbackPollIntervalMs: 120,
    });

    try {
      await worker.start();
      const dagRes = await app.inject({
        method: 'POST',
        url: '/api/dags',
        payload: {
          name: 'Failing Upstream DAG',
          nodes: [
            {
              key: 'root_fail',
              type: 'chaos.fail',
              maxAttempts: 1,
              payload: { delayMs: 10, alwaysFail: true },
            },
            {
              key: 'downstream_child',
              type: 'noop',
              dependsOn: ['root_fail'],
            },
          ],
        },
      });
      const { dag } = dagRes.json() as { dag: { id: string } };

      await waitFor(async () => {
        const res = await app.inject({
          method: 'GET',
          url: `/api/dags/${dag.id}`,
        });
        const body = res.json() as {
          dag: { status: string };
          nodes: Array<{ dagNodeKey: string; state: string }>;
        };
        const root = body.nodes.find((n) => n.dagNodeKey === 'root_fail');
        const child = body.nodes.find((n) => n.dagNodeKey === 'downstream_child');
        return (
          body.dag.status === 'failed' &&
          root?.state === 'dlq' &&
          child?.state === 'failed'
        );
      }, 8_000);
    } finally {
      await worker.stop({ graceful: true });
      await app.close();
      await redisEnv.close();
    }
  });

  it('enforces Redis Lua sliding-window rate limits globally across workers without burning attempts', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();

    const limiter = new RedisSlidingWindowRateLimiter(
      redisEnv.coordinator.getCommandClient(),
      'leaseflow:test-rl:',
    );
    const t0 = 100_000;
    const r1 = await limiter.acquire('payments', 2, 1000, t0);
    const r2 = await limiter.acquire('payments', 2, 1000, t0 + 100);
    const r3 = await limiter.acquire('payments', 2, 1000, t0 + 200);
    const r4 = await limiter.acquire('payments', 2, 1000, t0 + 1050);

    expect(r1.allowed).toBe(true);
    expect(r2.allowed).toBe(true);
    expect(r3.allowed).toBe(false);
    expect(r3.retryAfterMs).toBe(800);
    expect(r4.allowed).toBe(true);

    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });
    const workers = ['rl-w1', 'rl-w2'].map(
      (id) =>
        new LeaseFlowWorker({
          workerId: id,
          pool: db.pool,
          redis: redisEnv.coordinator,
          concurrency: 3,
          leaseDurationMs: 4000,
          heartbeatIntervalMs: 1000,
          reaperIntervalMs: 1000,
          fallbackPollIntervalMs: 100,
        }),
    );

    try {
      await app.inject({
        method: 'PUT',
        url: '/api/queues/throttled/policy',
        payload: { maxPerWindow: 3, windowMs: 350 },
      });

      const jobCount = 8;
      await Promise.all(
        Array.from({ length: jobCount }, (_, idx) =>
          app.inject({
            method: 'POST',
            url: '/api/jobs',
            payload: {
              queue: 'throttled',
              type: 'noop',
              maxAttempts: 2,
              payload: { delayMs: 5, idx },
            },
          }),
        ),
      );

      const started = Date.now();
      await Promise.all(workers.map((w) => w.start()));

      await waitFor(async () => {
        const res = await db.pool.query<{ cnt: number }>(
          "SELECT COUNT(*)::int AS cnt FROM jobs WHERE queue = 'throttled' AND state = 'completed';",
        );
        return res.rows[0]!.cnt === jobCount;
      }, 10_000);

      const elapsedMs = Date.now() - started;
      // 8 jobs at 3 jobs / 350ms requires at least 2 full windows (~700ms) before final batch
      expect(elapsedMs).toBeGreaterThanOrEqual(550);
    } finally {
      await Promise.all(workers.map((w) => w.stop({ graceful: true })));
      await app.close();
      await redisEnv.close();
    }
  });

  it('supports Playground Chaos endpoints (burst, kill worker-2 -> stale reclaim, revive) and live SSE stream', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const worker1 = new LeaseFlowWorker({
      workerId: 'worker-1',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 3,
      leaseDurationMs: 900,
      heartbeatIntervalMs: 300,
      reaperIntervalMs: 250,
      fallbackPollIntervalMs: 150,
    });
    const worker2 = new LeaseFlowWorker({
      workerId: 'worker-2',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 2,
      leaseDurationMs: 900,
      heartbeatIntervalMs: 300,
      reaperIntervalMs: 300,
      fallbackPollIntervalMs: 150,
    });

    worker2.registerHandler('chaos.slow', async (_job, ctx) => {
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(resolve, 2500);
        ctx.signal.addEventListener('abort', () => {
          clearTimeout(t);
          reject(new Error('killed'));
        });
      });
      return { by: 'worker-2' };
    });
    worker1.registerHandler('chaos.slow', async () => ({ by: 'worker-1' }));

    try {
      // Zero-login snapshot auto-seeds when DB is empty
      const snapRes = await app.inject({
        method: 'GET',
        url: '/api/playground/snapshot',
      });
      expect(snapRes.statusCode).toBe(200);
      const snap = snapRes.json() as {
        stats: { total: number };
        dags: unknown[];
      };
      expect(snap.stats.total).toBeGreaterThan(0);
      expect(snap.dags.length).toBeGreaterThan(0);

      // Reset playground, then test SSE live stream over real HTTP
      await app.inject({ method: 'POST', url: '/api/playground/reset' });
      const address = await app.listen({ port: 0, host: '127.0.0.1' });

      const controller = new AbortController();
      const sseResponse = await fetch(`${address}/api/stream`, {
        signal: controller.signal,
      });
      expect(sseResponse.status).toBe(200);
      expect(sseResponse.headers.get('content-type')).toContain(
        'text/event-stream',
      );
      const reader = sseResponse.body!.getReader();
      try {
        const firstChunk = await reader.read();
        const sseText = new TextDecoder().decode(firstChunk.value);
        expect(sseText).toContain('event: snapshot');
      } finally {
        await reader.cancel().catch(() => {});
        controller.abort();
      }

      // Test Chaos Simulator Kill Worker #2 & Revive Worker #2
      await app.inject({ method: 'POST', url: '/api/playground/reset' });
      await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: { type: 'chaos.slow', maxAttempts: 3, backoffBaseMs: 0 },
      });

      await worker2.start();
      await waitFor(async () => {
        const r = await db.pool.query<{ state: string; locked_by: string | null }>(
          'SELECT state, locked_by FROM jobs LIMIT 1;',
        );
        return r.rows[0]?.state === 'active' && r.rows[0]?.locked_by === 'worker-2';
      });

      const killRes = await app.inject({
        method: 'POST',
        url: '/api/playground/kill-worker',
        payload: { workerId: 'worker-2' },
      });
      expect(killRes.statusCode).toBe(200);

      await waitFor(async () => worker2.getStatus() === 'dead');

      await worker1.start();
      await waitFor(async () => {
        const r = await db.pool.query<{ state: string; stale_recoveries: number }>(
          'SELECT state, stale_recoveries FROM jobs LIMIT 1;',
        );
        return (
          r.rows[0]?.state === 'completed' &&
          (r.rows[0]?.stale_recoveries ?? 0) >= 1
        );
      }, 10_000);

      await app.inject({
        method: 'POST',
        url: '/api/playground/revive-worker',
        payload: { workerId: 'worker-2' },
      });
      await waitFor(async () => worker2.getStatus() === 'running');

      // Burst 40 jobs via Playground endpoint
      const burstRes = await app.inject({
        method: 'POST',
        url: '/api/playground/burst',
        payload: { count: 40, delayMs: 10 },
      });
      expect(burstRes.statusCode).toBe(201);
      expect((burstRes.json() as { enqueued: number }).enqueued).toBe(40);
    } finally {
      await worker1.stop({ graceful: true });
      await worker2.stop({ graceful: true });
      await app.close();
      await redisEnv.close();
    }
  });
});
