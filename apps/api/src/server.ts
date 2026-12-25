import Fastify, { type FastifyInstance } from 'fastify';
import cors from '@fastify/cors';
import type { Pool } from 'pg';
import type { RedisCoordinator } from '@leaseflow/shared';
import {
  ConflictError,
  JobService,
  NotFoundError,
  ValidationError,
} from './services/job-service.js';
import { registerHealthRoutes } from './routes/health.js';
import { registerJobRoutes } from './routes/jobs.js';
import { registerDlqRoutes } from './routes/dlq.js';
import { registerWorkerRoutes } from './routes/workers.js';
import { registerDagRoutes } from './routes/dags.js';
import { registerQueueRoutes } from './routes/queues.js';
import { registerPlaygroundRoutes } from './routes/playground.js';
import { registerStreamRoutes } from './routes/stream.js';

export interface BuildServerOptions {
  pool: Pool;
  redis: RedisCoordinator;
  enableLogger?: boolean;
}

export async function buildServer(
  options: BuildServerOptions,
): Promise<FastifyInstance> {
  const app = Fastify({
    logger: options.enableLogger ?? false,
  });

  await app.register(cors, {
    origin: true,
    methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
  });

  app.setErrorHandler((error, _request, reply) => {
    if (error instanceof ValidationError) {
      return reply
        .status(400)
        .send({ error: 'VALIDATION_ERROR', message: error.message });
    }
    if (error instanceof NotFoundError) {
      return reply.status(404).send({ error: 'NOT_FOUND', message: error.message });
    }
    if (error instanceof ConflictError) {
      return reply.status(409).send({ error: 'CONFLICT', message: error.message });
    }
    const statusCode =
      typeof (error as { statusCode?: unknown }).statusCode === 'number'
        ? (error as { statusCode: number }).statusCode
        : 500;
    const message =
      error instanceof Error ? error.message : 'Internal server error';
    return reply.status(statusCode).send({
      error: statusCode >= 500 ? 'INTERNAL_ERROR' : 'BAD_REQUEST',
      message,
    });
  });

  const jobService = new JobService(options.pool, options.redis);

  registerHealthRoutes(app, options.pool, options.redis);
  registerJobRoutes(app, jobService);
  registerDlqRoutes(app, jobService);
  registerWorkerRoutes(app, jobService);
  registerDagRoutes(app, jobService);
  registerQueueRoutes(app, jobService);
  registerPlaygroundRoutes(app, jobService, options.redis);
  registerStreamRoutes(app, jobService, options.redis);

  return app;
}
