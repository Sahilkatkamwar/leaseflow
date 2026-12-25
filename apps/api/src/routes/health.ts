import type { FastifyInstance } from 'fastify';
import type { Pool } from 'pg';
import { checkDatabaseHealth, type RedisCoordinator } from '@leaseflow/shared';

export function registerHealthRoutes(
  app: FastifyInstance,
  pool: Pool,
  redis: RedisCoordinator,
): void {
  app.get('/health', async (_request, reply) => {
    const [postgres, redisOk] = await Promise.all([
      checkDatabaseHealth(pool),
      redis.checkHealth(),
    ]);

    const status = postgres ? 200 : 503;
    return reply.status(status).send({
      status: postgres ? 'ok' : 'degraded',
      service: 'leaseflow-api',
      postgres,
      redis: redisOk,
      timestamp: new Date().toISOString(),
    });
  });
}
