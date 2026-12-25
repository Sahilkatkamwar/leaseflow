import type { FastifyInstance } from 'fastify';
import type { JobService } from '../services/job-service.js';

export function registerWorkerRoutes(
  app: FastifyInstance,
  jobService: JobService,
): void {
  app.get('/api/workers', async () => {
    const workers = await jobService.listWorkers();
    return { workers };
  });
}
