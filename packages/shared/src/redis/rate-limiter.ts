import crypto from 'node:crypto';
import type { Redis } from 'ioredis';

export type RateLimitRedisClient = Pick<Redis, 'eval' | 'zremrangebyscore' | 'zcard' | 'zrange'>;

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  retryAfterMs: number;
}

const SLIDING_WINDOW_ACQUIRE_LUA = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[3]) - tonumber(ARGV[1]))
local count = redis.call('ZCARD', KEYS[1])
if count < tonumber(ARGV[2]) then
  redis.call('ZADD', KEYS[1], tonumber(ARGV[3]), ARGV[4])
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
  return {1, tonumber(ARGV[2]) - count - 1, 0}
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local retryAfterMs = 100
if oldest[2] ~= nil then
  retryAfterMs = math.max(1, math.ceil(tonumber(oldest[2]) + tonumber(ARGV[1]) - tonumber(ARGV[3])))
end
return {0, 0, retryAfterMs}
`;

const SLIDING_WINDOW_PEEK_LUA = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[3]) - tonumber(ARGV[1]))
local count = redis.call('ZCARD', KEYS[1])
if count < tonumber(ARGV[2]) then
  return {1, tonumber(ARGV[2]) - count, 0}
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local retryAfterMs = 100
if oldest[2] ~= nil then
  retryAfterMs = math.max(1, math.ceil(tonumber(oldest[2]) + tonumber(ARGV[1]) - tonumber(ARGV[3])))
end
return {0, 0, retryAfterMs}
`;

/**
 * Atomic Redis Lua sliding-window rate limiter per queue.
 * Enforces a global throughput ceiling across all distributed worker containers.
 */
export class RedisSlidingWindowRateLimiter {
  constructor(
    private readonly redis: RateLimitRedisClient,
    private readonly keyPrefix = 'leaseflow:ratelimit:',
  ) {}

  async acquire(
    queue: string,
    maxPerWindow: number,
    windowMs: number,
    nowMs = Date.now(),
  ): Promise<RateLimitResult> {
    const key = `${this.keyPrefix}${queue}`;
    const member = `${nowMs}:${crypto.randomUUID()}`;
    const raw = (await this.redis.eval(
      SLIDING_WINDOW_ACQUIRE_LUA,
      1,
      key,
      windowMs,
      maxPerWindow,
      nowMs,
      member,
    )) as [number | string, number | string, number | string];

    return {
      allowed: Number(raw[0]) === 1,
      remaining: Number(raw[1]),
      retryAfterMs: Number(raw[2]),
    };
  }

  async peek(
    queue: string,
    maxPerWindow: number,
    windowMs: number,
    nowMs = Date.now(),
  ): Promise<RateLimitResult> {
    const key = `${this.keyPrefix}${queue}`;
    const raw = (await this.redis.eval(
      SLIDING_WINDOW_PEEK_LUA,
      1,
      key,
      windowMs,
      maxPerWindow,
      nowMs,
    )) as [number | string, number | string, number | string];

    return {
      allowed: Number(raw[0]) === 1,
      remaining: Number(raw[1]),
      retryAfterMs: Number(raw[2]),
    };
  }
}
