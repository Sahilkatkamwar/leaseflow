import type { FastifyInstance } from 'fastify';
import type { RedisCoordinator, StreamEvent } from '@leaseflow/shared';
import type { JobService } from '../services/job-service.js';

export function registerStreamRoutes(
  app: FastifyInstance,
  jobService: JobService,
  redis: RedisCoordinator,
): void {
  const activeClosers = new Set<() => void>();

  const closeAllStreams = () => {
    for (const closeStream of activeClosers) {
      closeStream();
    }
    activeClosers.clear();
  };

  // preClose runs BEFORE Fastify's server.close() waits for open SSE connections.
  app.addHook('preClose', async () => {
    closeAllStreams();
  });

  app.addHook('onClose', async () => {
    closeAllStreams();
  });

  app.get('/api/stream', async (request, reply) => {
    reply.hijack();
    const raw = reply.raw;

    raw.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
      'Access-Control-Allow-Origin': '*',
    });

    let closed = false;
    let unsub: (() => void) | null = null;
    let interval: NodeJS.Timeout | null = null;

    const writeEvent = (eventName: string, data: unknown) => {
      if (closed || raw.destroyed || raw.writableEnded) {
        return;
      }
      raw.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
    };

    const sendSnapshot = async () => {
      if (closed) {
        return;
      }
      try {
        const snapshot = await jobService.getDashboardSnapshot();
        writeEvent('snapshot', snapshot);
      } catch {
        // Skip transient snapshot failure; next tick recovers.
      }
    };

    const cleanup = () => {
      if (closed) {
        return;
      }
      closed = true;
      if (interval) {
        clearInterval(interval);
        interval = null;
      }
      if (unsub) {
        unsub();
        unsub = null;
      }
      activeClosers.delete(cleanup);
      if (!raw.writableEnded) {
        raw.end();
      }
    };

    activeClosers.add(cleanup);
    raw.on('close', cleanup);
    request.raw.on('close', cleanup);
    request.raw.socket?.on('close', cleanup);

    await jobService.seedPlaygroundIfEmpty().catch(() => false);
    if (closed) {
      return;
    }

    await sendSnapshot();
    if (closed) {
      return;
    }

    unsub = redis.onEvent((event: StreamEvent) => {
      writeEvent('transition', event);
    });

    interval = setInterval(() => {
      void sendSnapshot();
    }, 1000);
  });
}
