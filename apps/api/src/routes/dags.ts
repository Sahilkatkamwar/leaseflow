import type { FastifyInstance } from 'fastify';
import type { CreateDagInput } from '@leaseflow/shared';
import type { JobService } from '../services/job-service.js';

export function registerDagRoutes(
  app: FastifyInstance,
  jobService: JobService,
): void {
  app.post<{ Body: CreateDagInput }>('/api/dags', async (request, reply) => {
    const created = await jobService.createDag(
      request.body ?? ({} as CreateDagInput),
    );
    return reply.status(201).send(created);
  });

  app.get<{ Querystring: { limit?: string } }>('/api/dags', async (request) => {
    const limit = request.query.limit ? Number(request.query.limit) : 20;
    const dags = await jobService.listDags(limit);
    return { dags };
  });

  app.get<{ Params: { id: string } }>('/api/dags/:id', async (request) => {
    return jobService.getDagById(request.params.id);
  });
}
