import type { FastifyInstance } from 'fastify';
import type { RedisCoordinator } from '@leaseflow/shared';
import type { JobService } from '../services/job-service.js';

const JOB_TYPES = ['payment.capture', 'email.send', 'image.resize', 'report.build'] as const;
const QUEUES = ['payments', 'emails', 'media', 'default'] as const;

export function registerPlaygroundRoutes(
  app: FastifyInstance,
  jobService: JobService,
  redis: RedisCoordinator,
): void {
  app.get('/api/playground/snapshot', async () => {
    await jobService.seedPlaygroundIfEmpty();
    return jobService.getDashboardSnapshot();
  });

  app.post<{
    Body: { count?: number; queue?: string; delayMs?: number };
  }>('/api/playground/burst', async (request, reply) => {
    const count = Math.min(500, Math.max(1, Math.trunc(request.body?.count ?? 200)));
    const fixedQueue = request.body?.queue?.trim();
    const baseDelay = request.body?.delayMs;

    const jobs = await jobService.enqueueBulk(
      Array.from({ length: count }, (_, idx) => {
        const queue = fixedQueue || QUEUES[idx % QUEUES.length]!;
        const type = JOB_TYPES[idx % JOB_TYPES.length]!;
        const delayMs =
          typeof baseDelay === 'number'
            ? Math.max(0, baseDelay)
            : 180 + (idx % 6) * 75;
        return {
          queue,
          type,
          priority: idx % 10 === 0 ? 5 : 0,
          maxAttempts: 3,
          backoffBaseMs: 300,
          payload: {
            delayMs,
            batchSeq: idx + 1,
            playground: true,
          },
        };
      }),
    );

    return reply.status(201).send({
      enqueued: jobs.length,
      queue: fixedQueue || 'mixed',
    });
  });

  app.post('/api/playground/sample-dag', async (_request, reply) => {
    const dag = await jobService.createSampleOrderDag();
    return reply.status(201).send(dag);
  });

  app.post('/api/playground/rate-limit-demo', async (_request, reply) => {
    const policy = await jobService.upsertQueuePolicy('rate-limited', 5, 1000);
    const jobs = await jobService.enqueueBulk(
      Array.from({ length: 24 }, (_, idx) => ({
        queue: 'rate-limited',
        type: 'payment.capture',
        payload: { delayMs: 80, rateLimitedDemo: true, seq: idx + 1 },
      })),
    );
    return reply.status(201).send({ policy, enqueued: jobs.length });
  });

  app.post('/api/playground/poison-pill', async (_request, reply) => {
    const result = await jobService.enqueue({
      queue: 'payments',
      type: 'chaos.fail',
      maxAttempts: 3,
      backoffBaseMs: 350,
      payload: {
        delayMs: 120,
        alwaysFail: true,
        errorMessage: 'Downstream payment gateway 502 Bad Gateway',
      },
    });
    return reply.status(201).send(result);
  });

  app.post<{ Body: { workerId?: string } }>(
    '/api/playground/kill-worker',
    async (request) => {
      const workerId = request.body?.workerId?.trim() || 'worker-2';
      await redis.publishWorkerControl({
        action: 'kill',
        workerId,
        issuedAt: new Date().toISOString(),
      });
      return { ok: true, action: 'kill', workerId };
    },
  );

  app.post<{ Body: { workerId?: string } }>(
    '/api/playground/revive-worker',
    async (request) => {
      const workerId = request.body?.workerId?.trim() || 'worker-2';
      await redis.publishWorkerControl({
        action: 'revive',
        workerId,
        issuedAt: new Date().toISOString(),
      });
      return { ok: true, action: 'revive', workerId };
    },
  );

  app.post('/api/playground/reset', async () => {
    await jobService.resetPlayground();
    return { ok: true };
  });
}
