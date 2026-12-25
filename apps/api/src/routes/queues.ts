import type { FastifyInstance } from 'fastify';
import type { JobService } from '../services/job-service.js';

export function registerQueueRoutes(
  app: FastifyInstance,
  jobService: JobService,
): void {
  app.get('/api/queues/policies', async () => {
    const policies = await jobService.listQueuePolicies();
    return { policies };
  });

  app.put<{
    Params: { queue: string };
    Body: { maxPerWindow: number; windowMs: number };
  }>('/api/queues/:queue/policy', async (request) => {
    const policy = await jobService.upsertQueuePolicy(
      request.params.queue,
      Number(request.body?.maxPerWindow),
      Number(request.body?.windowMs),
    );
    return { policy };
  });

  app.delete<{ Params: { queue: string } }>(
    '/api/queues/:queue/policy',
    async (request, reply) => {
      await jobService.deleteQueuePolicy(request.params.queue);
      return reply.status(204).send();
    },
  );
}
