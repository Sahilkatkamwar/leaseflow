import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { calculateRetryDelayMs, canTransition } from '@leaseflow/shared';
import { buildServer } from '../apps/api/src/server.js';
import { LeaseFlowWorker } from '../apps/worker/src/worker.js';
import { WorkerRepository } from '../apps/worker/src/repository.js';
import { createTestRedisCoordinator, startTestDatabase, type TestDbHarness } from './helpers/test-env.js';

async function waitFor(
  predicate: () => Promise<boolean>,
  timeoutMs = 10_000,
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

describe('LeaseFlow Phase 1 — Core Distributed Engine', () => {
  let db: TestDbHarness;

  beforeAll(async () => {
    db = await startTestDatabase();
  });

  afterAll(async () => {
    await db.stop();
  });

  beforeEach(async () => {
    await db.reset();
  });

  it('computes exponential backoff with bounded jitter and enforces state machine transitions', () => {
    expect(canTransition('pending', 'active')).toBe(true);
    expect(canTransition('active', 'stale')).toBe(true);
    expect(canTransition('stale', 'active')).toBe(true);
    expect(canTransition('completed', 'pending')).toBe(false);

    const d1 = calculateRetryDelayMs(1, { baseDelayMs: 500, jitterRatio: 0.5, random: () => 0 });
    const d2 = calculateRetryDelayMs(2, { baseDelayMs: 500, jitterRatio: 0.5, random: () => 1 });
    const d3 = calculateRetryDelayMs(3, { baseDelayMs: 500, jitterRatio: 0.5, random: () => 0.5 });

    expect(d1).toBe(250);
    expect(d2).toBe(1000);
    expect(d3).toBe(1500);
  });

  it('deduplicates concurrent and repeated submissions by idempotencyKey without duplicate DB rows', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    try {
      const payload = {
        queue: 'payments',
        type: 'payment.capture',
        idempotencyKey: 'order-9988-capture',
        payload: { amountCents: 4999, currency: 'USD' },
      };

      const responses = await Promise.all(
        Array.from({ length: 8 }, () =>
          app.inject({ method: 'POST', url: '/api/jobs', payload }),
        ),
      );

      const bodies = responses.map((r) => ({
        status: r.statusCode,
        body: r.json() as { job: { id: string }; deduplicated: boolean },
      }));

      const created = bodies.filter((b) => b.status === 201 && !b.body.deduplicated);
      const deduped = bodies.filter((b) => b.status === 200 && b.body.deduplicated);

      expect(created).toHaveLength(1);
      expect(deduped).toHaveLength(7);

      const uniqueIds = new Set(bodies.map((b) => b.body.job.id));
      expect(uniqueIds.size).toBe(1);

      const { rows } = await db.pool.query('SELECT COUNT(*)::int AS cnt FROM jobs;');
      expect(rows[0].cnt).toBe(1);
    } finally {
      await app.close();
      await redisEnv.close();
    }
  });

  it('prevents double-claiming across concurrent competing workers via SELECT ... FOR UPDATE SKIP LOCKED', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const executionCounts = new Map<string, number>();
    const workers = ['worker-1', 'worker-2', 'worker-3'].map((id) => {
      const w = new LeaseFlowWorker({
        workerId: id,
        pool: db.pool,
        redis: redisEnv.coordinator,
        concurrency: 4,
        leaseDurationMs: 5000,
        heartbeatIntervalMs: 1000,
        reaperIntervalMs: 1000,
        fallbackPollIntervalMs: 250,
      });
      w.registerHandler('payment.capture', async (job) => {
        executionCounts.set(job.id, (executionCounts.get(job.id) ?? 0) + 1);
        await new Promise((r) => setTimeout(r, 25));
        return { capturedBy: id };
      });
      return w;
    });

    try {
      const totalJobs = 45;
      await Promise.all(
        Array.from({ length: totalJobs }, (_, i) =>
          app.inject({
            method: 'POST',
            url: '/api/jobs',
            payload: {
              queue: 'payments',
              type: 'payment.capture',
              payload: { index: i },
            },
          }),
        ),
      );

      await Promise.all(workers.map((w) => w.start()));

      await waitFor(async () => {
        const res = await db.pool.query<{ cnt: number }>(
          "SELECT COUNT(*)::int AS cnt FROM jobs WHERE state = 'completed';",
        );
        return res.rows[0]!.cnt === totalJobs;
      }, 12_000);

      expect(executionCounts.size).toBe(totalJobs);
      for (const count of executionCounts.values()) {
        expect(count).toBe(1);
      }

      const workerStats = await db.pool.query<{
        worker_id: string;
        processed_count: string;
      }>('SELECT worker_id, processed_count FROM workers ORDER BY worker_id;');
      const sumProcessed = workerStats.rows.reduce(
        (acc, r) => acc + Number(r.processed_count),
        0,
      );
      expect(sumProcessed).toBe(totalJobs);
    } finally {
      await Promise.all(workers.map((w) => w.stop({ graceful: true })));
      await app.close();
      await redisEnv.close();
    }
  });

  it('recovers stale leases after worker crash (simulated kill -9) without duplicate completion', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const completedIds: string[] = [];
    const worker2 = new LeaseFlowWorker({
      workerId: 'worker-2',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 2,
      leaseDurationMs: 900,
      heartbeatIntervalMs: 300,
      reaperIntervalMs: 300,
      fallbackPollIntervalMs: 200,
    });
    const worker1 = new LeaseFlowWorker({
      workerId: 'worker-1',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 2,
      leaseDurationMs: 900,
      heartbeatIntervalMs: 300,
      reaperIntervalMs: 250,
      fallbackPollIntervalMs: 200,
    });

    worker2.registerHandler('slow.task', async (_job, ctx) => {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, 2500);
        ctx.signal.addEventListener('abort', () => {
          clearTimeout(timer);
          reject(new Error('aborted'));
        });
      });
      return { by: 'worker-2' };
    });

    worker1.registerHandler('slow.task', async (job) => {
      completedIds.push(job.id);
      return { by: 'worker-1' };
    });

    try {
      const submitRes = await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: {
          type: 'slow.task',
          maxAttempts: 3,
          backoffBaseMs: 0,
        },
      });
      const { job } = submitRes.json() as { job: { id: string } };

      await worker2.start();
      await waitFor(async () => {
        const r = await db.pool.query<{ state: string; locked_by: string | null }>(
          'SELECT state, locked_by FROM jobs WHERE id = $1;',
          [job.id],
        );
        return r.rows[0]?.state === 'active' && r.rows[0]?.locked_by === 'worker-2';
      });

      // Abruptly crash worker-2 mid-task without releasing its PostgreSQL lease.
      await worker2.simulateCrash();

      // Now bring worker-1 online; its reaper should mark the expired lease stale and reclaim it.
      await worker1.start();

      await waitFor(async () => {
        const r = await db.pool.query<{ state: string; stale_recoveries: number }>(
          'SELECT state, stale_recoveries FROM jobs WHERE id = $1;',
          [job.id],
        );
        return r.rows[0]?.state === 'completed';
      }, 10_000);

      expect(completedIds).toEqual([job.id]);

      const detailRes = await app.inject({
        method: 'GET',
        url: `/api/jobs/${job.id}`,
      });
      const detail = detailRes.json() as {
        job: { staleRecoveries: number; attempts: number; result: { by: string } };
        events: Array<{ eventType: string }>;
      };

      expect(detail.job.staleRecoveries).toBeGreaterThanOrEqual(1);
      expect(detail.job.attempts).toBe(2);
      expect(detail.job.result.by).toBe('worker-1');
      expect(detail.events.map((e) => e.eventType)).toContain('stale');

      // Verify fencing token prevents a zombie worker with an old leaseToken from completing it again.
      const repo = new WorkerRepository(db.pool);
      const staleComplete = await repo.completeJob({
        jobId: job.id,
        workerId: 'worker-2',
        leaseToken: '00000000-0000-0000-0000-000000000000',
        result: { duplicate: true },
      });
      expect(staleComplete.job).toBeNull();
    } finally {
      await worker1.stop({ graceful: true });
      await worker2.stop({ graceful: false });
      await app.close();
      await redisEnv.close();
    }
  });

  it('retries transient failures with backoff, moves exhausted jobs to DLQ, and replays from DLQ', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const worker = new LeaseFlowWorker({
      workerId: 'worker-retry',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 2,
      leaseDurationMs: 4000,
      heartbeatIntervalMs: 1000,
      reaperIntervalMs: 1000,
      fallbackPollIntervalMs: 150,
    });

    try {
      await worker.start();

      // 1. Transient failure that succeeds on attempt 3
      const transientRes = await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: {
          type: 'email.send',
          maxAttempts: 3,
          backoffBaseMs: 50,
          payload: { delayMs: 10, failUntilAttempt: 3 },
        },
      });
      const transientId = (transientRes.json() as { job: { id: string } }).job.id;

      // 2. Permanent failure that exhausts attempts and moves to DLQ
      const dlqRes = await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: {
          type: 'chaos.fail',
          maxAttempts: 2,
          backoffBaseMs: 40,
          payload: { delayMs: 10, alwaysFail: true, errorMessage: 'Upstream 500' },
        },
      });
      const dlqId = (dlqRes.json() as { job: { id: string } }).job.id;

      await waitFor(async () => {
        const res = await db.pool.query<{ id: string; state: string; attempts: number }>(
          'SELECT id, state, attempts FROM jobs WHERE id = ANY($1::uuid[]);',
          [[transientId, dlqId]],
        );
        const byId = new Map(res.rows.map((r) => [r.id, r]));
        return (
          byId.get(transientId)?.state === 'completed' &&
          byId.get(dlqId)?.state === 'dlq'
        );
      }, 10_000);

      const dlqList = await app.inject({ method: 'GET', url: '/api/dlq' });
      const dlqBody = dlqList.json() as { jobs: Array<{ id: string; lastError: string }> };
      expect(dlqBody.jobs).toHaveLength(1);
      expect(dlqBody.jobs[0]!.id).toBe(dlqId);
      expect(dlqBody.jobs[0]!.lastError).toBe('Upstream 500');

      // Flip payload so replay succeeds, then replay via DLQ API
      await db.pool.query(
        `UPDATE jobs SET payload = '{"delayMs": 10}'::jsonb WHERE id = $1;`,
        [dlqId],
      );
      const replayRes = await app.inject({
        method: 'POST',
        url: `/api/dlq/${dlqId}/replay`,
      });
      expect(replayRes.statusCode).toBe(200);

      await waitFor(async () => {
        const r = await db.pool.query<{ state: string }>(
          'SELECT state FROM jobs WHERE id = $1;',
          [dlqId],
        );
        return r.rows[0]?.state === 'completed';
      }, 8_000);
    } finally {
      await worker.stop({ graceful: true });
      await app.close();
      await redisEnv.close();
    }
  });

  it('gracefully drains in-flight jobs on SIGTERM stop without abandoning work', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    const worker = new LeaseFlowWorker({
      workerId: 'worker-drain',
      pool: db.pool,
      redis: redisEnv.coordinator,
      concurrency: 1,
      leaseDurationMs: 5000,
      heartbeatIntervalMs: 1000,
      reaperIntervalMs: 1000,
      fallbackPollIntervalMs: 150,
      shutdownGraceMs: 5000,
    });

    let started = false;
    worker.registerHandler('drain.test', async () => {
      started = true;
      await new Promise((r) => setTimeout(r, 350));
      return { drainedCleanly: true };
    });

    try {
      const res = await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: { type: 'drain.test' },
      });
      const jobId = (res.json() as { job: { id: string } }).job.id;

      await worker.start();
      await waitFor(async () => started);

      // Trigger graceful stop while job is mid-flight
      await worker.stop({ graceful: true });

      const dbRes = await db.pool.query<{ state: string; result: { drainedCleanly: boolean } }>(
        'SELECT state, result FROM jobs WHERE id = $1;',
        [jobId],
      );
      expect(dbRes.rows[0]?.state).toBe('completed');
      expect(dbRes.rows[0]?.result.drainedCleanly).toBe(true);
    } finally {
      await app.close();
      await redisEnv.close();
    }
  });

  it('serves health, job listing/filtering, cancellation, manual retry, worker listing, and UUID validation', async () => {
    const redisEnv = createTestRedisCoordinator();
    await redisEnv.coordinator.startSubscriptions();
    const app = await buildServer({ pool: db.pool, redis: redisEnv.coordinator });

    try {
      const healthRes = await app.inject({ method: 'GET', url: '/health' });
      expect(healthRes.statusCode).toBe(200);
      expect(healthRes.json()).toMatchObject({ status: 'ok', postgres: true });

      const invalidIdRes = await app.inject({
        method: 'GET',
        url: '/api/jobs/not-a-uuid',
      });
      expect(invalidIdRes.statusCode).toBe(400);

      const createRes = await app.inject({
        method: 'POST',
        url: '/api/jobs',
        payload: { queue: 'emails', type: 'email.send', payload: { to: 'a@b.com' } },
      });
      expect(createRes.statusCode).toBe(201);
      const createdId = (createRes.json() as { job: { id: string } }).job.id;

      const listRes = await app.inject({
        method: 'GET',
        url: '/api/jobs?queue=emails&state=pending',
      });
      expect(listRes.statusCode).toBe(200);
      const listBody = listRes.json() as {
        jobs: Array<{ id: string }>;
        stats: { pending: number; total: number };
      };
      expect(listBody.jobs).toHaveLength(1);
      expect(listBody.stats.pending).toBe(1);

      const cancelRes = await app.inject({
        method: 'DELETE',
        url: `/api/jobs/${createdId}`,
      });
      expect(cancelRes.statusCode).toBe(200);
      expect((cancelRes.json() as { job: { state: string } }).job.state).toBe('failed');

      const retryRes = await app.inject({
        method: 'POST',
        url: `/api/jobs/${createdId}/retry`,
      });
      expect(retryRes.statusCode).toBe(200);
      expect((retryRes.json() as { job: { state: string } }).job.state).toBe('pending');

      const workersRes = await app.inject({ method: 'GET', url: '/api/workers' });
      expect(workersRes.statusCode).toBe(200);
      expect(workersRes.json()).toHaveProperty('workers');
    } finally {
      await app.close();
      await redisEnv.close();
    }
  });
});
