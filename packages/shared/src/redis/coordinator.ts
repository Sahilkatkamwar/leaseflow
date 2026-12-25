import { Redis } from 'ioredis';
import {
  REDIS_CHANNELS,
  type StreamEvent,
  type WorkerControlCommand,
} from '../types.js';
import { createLogger, type Logger } from '../logger.js';

export type RedisClientLike = Pick<
  Redis,
  | 'publish'
  | 'subscribe'
  | 'unsubscribe'
  | 'on'
  | 'quit'
  | 'ping'
  | 'eval'
  | 'zremrangebyscore'
  | 'zcard'
  | 'zrange'
> & {
  duplicate?: () => Redis;
  status?: string;
};

export interface RedisCoordinatorOptions {
  redisUrl?: string;
  pubClient?: RedisClientLike;
  subClient?: RedisClientLike;
  logger?: Logger;
}

/**
 * Redis handles ONLY ephemeral speed & coordination (wakeups, event streaming,
 * worker control signals). Authoritative job state always lives in PostgreSQL.
 */
export class RedisCoordinator {
  private readonly pub: RedisClientLike;
  private readonly sub: RedisClientLike;
  private readonly ownsClients: boolean;
  private readonly logger: Logger;
  private readonly readyListeners = new Set<(queue: string) => void>();
  private readonly eventListeners = new Set<(event: StreamEvent) => void>();
  private readonly controlListeners = new Set<(cmd: WorkerControlCommand) => void>();
  private subscribed = false;

  constructor(options: RedisCoordinatorOptions) {
    this.logger = options.logger ?? createLogger('redis-coordinator');
    if (options.pubClient && options.subClient) {
      this.pub = options.pubClient;
      this.sub = options.subClient;
      this.ownsClients = false;
    } else if (options.pubClient) {
      this.pub = options.pubClient;
      this.sub = options.pubClient.duplicate
        ? options.pubClient.duplicate()
        : options.pubClient;
      this.ownsClients = false;
    } else {
      const url = options.redisUrl ?? 'redis://localhost:6379';
      const commonOpts = {
        maxRetriesPerRequest: 2,
        enableReadyCheck: true,
        retryStrategy: (times: number) => Math.min(2000, times * 150),
      };
      this.pub = new Redis(url, commonOpts);
      this.sub = new Redis(url, commonOpts);
      this.ownsClients = true;
    }

    this.pub.on('error', (err: Error) => {
      this.logger.warn({ err: err.message }, 'Redis pub client error');
    });
    this.sub.on('error', (err: Error) => {
      this.logger.warn({ err: err.message }, 'Redis sub client error');
    });

    this.sub.on('message', (channel: string, message: string) => {
      this.dispatchMessage(channel, message);
    });
  }

  private dispatchMessage(channel: string, raw: string): void {
    if (channel === REDIS_CHANNELS.JOBS_READY) {
      for (const listener of this.readyListeners) {
        listener(raw);
      }
      return;
    }

    try {
      const parsed = JSON.parse(raw) as unknown;
      if (channel === REDIS_CHANNELS.EVENTS) {
        for (const listener of this.eventListeners) {
          listener(parsed as StreamEvent);
        }
      } else if (channel === REDIS_CHANNELS.WORKER_CONTROL) {
        for (const listener of this.controlListeners) {
          listener(parsed as WorkerControlCommand);
        }
      }
    } catch (err) {
      this.logger.warn({ channel, err }, 'Failed to parse Redis pub/sub payload');
    }
  }

  async startSubscriptions(): Promise<void> {
    if (this.subscribed) {
      return;
    }
    await this.sub.subscribe(
      REDIS_CHANNELS.JOBS_READY,
      REDIS_CHANNELS.EVENTS,
      REDIS_CHANNELS.WORKER_CONTROL,
    );
    this.subscribed = true;
  }

  onJobReady(listener: (queue: string) => void): () => void {
    this.readyListeners.add(listener);
    return () => this.readyListeners.delete(listener);
  }

  onEvent(listener: (event: StreamEvent) => void): () => void {
    this.eventListeners.add(listener);
    return () => this.eventListeners.delete(listener);
  }

  onWorkerControl(listener: (cmd: WorkerControlCommand) => void): () => void {
    this.controlListeners.add(listener);
    return () => this.controlListeners.delete(listener);
  }

  async publishJobReady(queue = 'default'): Promise<void> {
    try {
      await this.pub.publish(REDIS_CHANNELS.JOBS_READY, queue);
    } catch (err) {
      this.logger.warn({ err, queue }, 'Redis publishJobReady failed (safety poll covers)');
    }
  }

  async publishEvent(event: StreamEvent): Promise<void> {
    try {
      await this.pub.publish(REDIS_CHANNELS.EVENTS, JSON.stringify(event));
    } catch (err) {
      this.logger.warn({ err }, 'Redis publishEvent failed');
    }
  }

  async publishWorkerControl(cmd: WorkerControlCommand): Promise<void> {
    await this.pub.publish(REDIS_CHANNELS.WORKER_CONTROL, JSON.stringify(cmd));
  }

  getCommandClient(): RedisClientLike {
    return this.pub;
  }

  async checkHealth(): Promise<boolean> {
    try {
      const pong = await this.pub.ping();
      return pong === 'PONG';
    } catch {
      return false;
    }
  }

  async close(): Promise<void> {
    if (this.subscribed) {
      try {
        await this.sub.unsubscribe(
          REDIS_CHANNELS.JOBS_READY,
          REDIS_CHANNELS.EVENTS,
          REDIS_CHANNELS.WORKER_CONTROL,
        );
      } catch {
        // Ignore unsubscribe failures during shutdown.
      }
      this.subscribed = false;
    }
    if (this.ownsClients) {
      await Promise.allSettled([this.pub.quit(), this.sub.quit()]);
    }
  }
}
