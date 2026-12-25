import type { FastifyInstance } from 'fastify';
import type { JobService } from '../services/job-service.js';

export function registerDlqRoutes(
  app: FastifyInstance,
  jobService: JobService,
): void {
  app.get<{ Querystring: { limit?: string; offset?: string } }>(
    '/api/dlq',
    async (request) => {
      const limit = request.query.limit ? Number(request.query.limit) : 50;
      const offset = request.query.offset ? Number(request.query.offset) : 0;
      const jobs = await jobService.listDlq(limit, offset);
      return { jobs };
    },
  );

  app.post<{ Params: { id: string } }>(
    '/api/dlq/:id/replay',
    async (request) => {
      const job = await jobService.replayDlq(request.params.id);
      return { job };
    },
  );
}
