import type { FastifyInstance } from 'fastify';
import type { EnqueueJobInput, JobState } from '@leaseflow/shared';
import type { JobService } from '../services/job-service.js';

export function registerJobRoutes(
  app: FastifyInstance,
  jobService: JobService,
): void {
  app.post<{ Body: EnqueueJobInput }>('/api/jobs', async (request, reply) => {
    const result = await jobService.enqueue(request.body ?? ({} as EnqueueJobInput));
    return reply.status(result.deduplicated ? 200 : 201).send(result);
  });

  app.get<{
    Querystring: {
      state?: JobState;
      queue?: string;
      limit?: string;
      offset?: string;
    };
  }>('/api/jobs', async (request) => {
    const { state, queue, limit, offset } = request.query;
    return jobService.listJobs({
      state,
      queue,
      limit: limit ? Number(limit) : undefined,
      offset: offset ? Number(offset) : undefined,
    });
  });

  app.get<{ Params: { id: string } }>('/api/jobs/:id', async (request) => {
    return jobService.getJobWithEvents(request.params.id);
  });

  app.post<{ Params: { id: string } }>('/api/jobs/:id/retry', async (request) => {
    const job = await jobService.retryJob(request.params.id);
    return { job };
  });

  app.delete<{ Params: { id: string } }>('/api/jobs/:id', async (request) => {
    const job = await jobService.cancelJob(request.params.id);
    return { job };
  });
}
