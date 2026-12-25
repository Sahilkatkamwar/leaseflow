import os from 'node:os';
import type { Pool } from 'pg';
import {
  createLogger,
  RedisSlidingWindowRateLimiter,
  type JobRecord,
  type Logger,
  type QueuePolicy,
  type RedisCoordinator,
  type WorkerControlCommand,
  type WorkerStatus,
} from '@leaseflow/shared';
import { HandlerRegistry, type JobHandler } from './handlers.js';
import { WorkerRepository } from './repository.js';

export interface LeaseFlowWorkerOptions {
  workerId: string;
  hostname?: string;
  pool: Pool;
  redis: RedisCoordinator;
  rateLimiter?: RedisSlidingWindowRateLimiter;
  concurrency?: number;
  leaseDurationMs?: number;
  heartbeatIntervalMs?: number;
  reaperIntervalMs?: number;
  fallbackPollIntervalMs?: number;
  shutdownGraceMs?: number;
  queues?: string[];
  registry?: HandlerRegistry;
  logger?: Logger;
}

interface ActiveLeaseEntry {
  job: JobRecord;
  leaseToken: string;
  abortController: AbortController;
  promise: Promise<void>;
  startedAtMs: number;
}

export class LeaseFlowWorker {
  readonly workerId: string;
  private readonly hostname: string;
  private readonly pool: Pool;
  private readonly redis: RedisCoordinator;
  private readonly rateLimiter: RedisSlidingWindowRateLimiter;
  private readonly repo: WorkerRepository;
  private readonly registry: HandlerRegistry;
  private readonly logger: Logger;
  private readonly concurrency: number;
  private readonly leaseDurationMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly reaperIntervalMs: number;
  private readonly fallbackPollIntervalMs: number;
  private readonly shutdownGraceMs: number;
  private readonly queues?: string[];

  private status: WorkerStatus = 'stopped';
  private activeLeases = new Map<string, ActiveLeaseEntry>();
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private reaperTimer: NodeJS.Timeout | null = null;
  private pollTimer: NodeJS.Timeout | null = null;
  private rateWakeupTimer: NodeJS.Timeout | null = null;
  private unsubReady: (() => void) | null = null;
  private unsubControl: (() => void) | null = null;
  private claimInProgress = false;
  private claimRequested = false;
  private activeClaimPromise: Promise<void> | null = null;
  private policyCache: { policies: Map<string, QueuePolicy>; fetchedAt: number } = {
    policies: new Map(),
    fetchedAt: 0,
  };

  constructor(options: LeaseFlowWorkerOptions) {
    this.workerId = options.workerId;
    this.hostname = options.hostname ?? os.hostname();
    this.pool = options.pool;
    this.redis = options.redis;
    this.rateLimiter =
      options.rateLimiter ??
      new RedisSlidingWindowRateLimiter(options.redis.getCommandClient());
    this.repo = new WorkerRepository(options.pool);
    this.registry = options.registry ?? new HandlerRegistry();
    this.logger =
      options.logger ?? createLogger(`leaseflow-worker:${this.workerId}`);
    this.concurrency = Math.max(1, options.concurrency ?? 4);
    this.leaseDurationMs = Math.max(500, options.leaseDurationMs ?? 8000);
    this.heartbeatIntervalMs = Math.max(
      200,
      options.heartbeatIntervalMs ?? 2000,
    );
    this.reaperIntervalMs = Math.max(200, options.reaperIntervalMs ?? 1500);
    this.fallbackPollIntervalMs = Math.max(
      200,
      options.fallbackPollIntervalMs ?? 2000,
    );
    this.shutdownGraceMs = Math.max(500, options.shutdownGraceMs ?? 10_000);
    this.queues = options.queues;
  }

  registerHandler(type: string, handler: JobHandler): void {
    this.registry.register(type, handler);
  }

  getStatus(): WorkerStatus {
    return this.status;
  }

  getActiveJobCount(): number {
    return this.activeLeases.size;
  }

  private async getPoliciesMap(): Promise<Map<string, QueuePolicy>> {
    const now = Date.now();
    if (now - this.policyCache.fetchedAt < 400) {
      return this.policyCache.policies;
    }
    try {
      const list = await this.repo.getQueuePolicies();
      const map = new Map(list.map((p) => [p.queue, p]));
      this.policyCache = { policies: map, fetchedAt: now };
      return map;
    } catch {
      return this.policyCache.policies;
    }
  }

  private scheduleRateWakeup(delayMs: number): void {
    if (this.status !== 'running' || this.rateWakeupTimer) {
      return;
    }
    const clamped = Math.max(25, Math.min(2000, delayMs + 10));
    this.rateWakeupTimer = setTimeout(() => {
      this.rateWakeupTimer = null;
      void this.triggerClaim();
    }, clamped);
  }

  async start(): Promise<void> {
    if (this.status === 'running') {
      return;
    }

    this.status = 'running';
    await this.repo.upsertWorkerHeartbeat({
      workerId: this.workerId,
      status: 'running',
      hostname: this.hostname,
      concurrency: this.concurrency,
      activeJobs: 0,
    });

    if (!this.unsubReady) {
      this.unsubReady = this.redis.onJobReady((queue) => {
        if (this.status !== 'running') {
          return;
        }
        if (this.queues && this.queues.length > 0 && !this.queues.includes(queue)) {
          return;
        }
        void this.triggerClaim();
      });
    }

    if (!this.unsubControl) {
      this.unsubControl = this.redis.onWorkerControl((cmd) => {
        void this.handleControlCommand(cmd);
      });
    }

    this.startTimers();
    await this.redis.publishEvent({
      kind: 'worker.status',
      workerId: this.workerId,
      status: 'running',
      activeJobs: this.activeLeases.size,
      processedCount: 0,
      failedCount: 0,
      timestamp: new Date().toISOString(),
    });

    this.logger.info(
      {
        workerId: this.workerId,
        concurrency: this.concurrency,
        leaseDurationMs: this.leaseDurationMs,
      },
      'Worker started',
    );

    void this.triggerClaim();
  }

  private startTimers(): void {
    this.clearTimers();
    this.heartbeatTimer = setInterval(() => {
      void this.tickHeartbeat();
    }, this.heartbeatIntervalMs);

    this.reaperTimer = setInterval(() => {
      void this.tickReaper();
    }, this.reaperIntervalMs);

    this.pollTimer = setInterval(() => {
      void this.triggerClaim();
    }, this.fallbackPollIntervalMs);
  }

  private clearTimers(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.reaperTimer) {
      clearInterval(this.reaperTimer);
      this.reaperTimer = null;
    }
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.rateWakeupTimer) {
      clearTimeout(this.rateWakeupTimer);
      this.rateWakeupTimer = null;
    }
  }

  private async handleControlCommand(cmd: WorkerControlCommand): Promise<void> {
    if (cmd.workerId !== this.workerId) {
      return;
    }
    if (cmd.action === 'kill') {
      await this.simulateCrash();
    } else if (cmd.action === 'revive') {
      await this.revive();
    }
  }

  /**
   * Simulates an abrupt SIGKILL (`kill -9`): stops heartbeats and timers immediately
   * without releasing active Postgres job leases, allowing the reaper to detect
   * expired leases and healthy workers to reclaim them.
   */
  async simulateCrash(): Promise<void> {
    if (this.status === 'dead') {
      return;
    }
    this.status = 'dead';
    this.clearTimers();
    for (const entry of this.activeLeases.values()) {
      entry.abortController.abort();
    }
    this.activeLeases.clear();
    try {
      await this.repo.setWorkerStatus(this.workerId, 'dead', 0);
      await this.redis.publishEvent({
        kind: 'worker.status',
        workerId: this.workerId,
        status: 'dead',
        activeJobs: 0,
        processedCount: 0,
        failedCount: 0,
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      this.logger.warn({ err }, 'Failed to publish crash status');
    }
    this.logger.warn({ workerId: this.workerId }, 'Worker simulated SIGKILL crash');
  }

  async revive(): Promise<void> {
    if (this.status === 'running') {
      return;
    }
    this.status = 'running';
    await this.repo.upsertWorkerHeartbeat({
      workerId: this.workerId,
      status: 'running',
      hostname: this.hostname,
      concurrency: this.concurrency,
      activeJobs: 0,
    });
    this.startTimers();
    await this.redis.publishEvent({
      kind: 'worker.status',
      workerId: this.workerId,
      status: 'running',
      activeJobs: 0,
      processedCount: 0,
      failedCount: 0,
      timestamp: new Date().toISOString(),
    });
    this.logger.info({ workerId: this.workerId }, 'Worker revived');
    void this.triggerClaim();
  }

  async stop(options: { graceful?: boolean } = {}): Promise<void> {
    const graceful = options.graceful ?? true;
    if (!graceful) {
      await this.simulateCrash();
      this.cleanupSubscriptions();
      return;
    }

    if (this.status === 'stopped') {
      return;
    }

    this.status = 'draining';
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.rateWakeupTimer) {
      clearTimeout(this.rateWakeupTimer);
      this.rateWakeupTimer = null;
    }

    try {
      await this.repo.setWorkerStatus(
        this.workerId,
        'draining',
        this.activeLeases.size,
      );
    } catch {
      // Ignore during shutdown if DB is already closing.
    }

    const deadline = Date.now() + this.shutdownGraceMs;
    if (this.activeClaimPromise) {
      await Promise.race([
        this.activeClaimPromise,
        new Promise<void>((resolve) =>
          setTimeout(resolve, Math.max(0, deadline - Date.now())),
        ),
      ]);
    }

    while (this.activeLeases.size > 0 && Date.now() < deadline) {
      const inFlight = Array.from(this.activeLeases.values()).map((e) => e.promise);
      this.logger.info(
        { workerId: this.workerId, inFlight: inFlight.length },
        'Draining in-flight jobs before shutdown',
      );
      await Promise.race([
        Promise.allSettled(inFlight),
        new Promise<void>((resolve) =>
          setTimeout(resolve, Math.max(0, deadline - Date.now())),
        ),
      ]);
    }

    this.clearTimers();
    this.cleanupSubscriptions();
    this.status = 'stopped';

    try {
      await this.repo.setWorkerStatus(this.workerId, 'stopped', 0);
    } catch {
      // Ignore during shutdown if DB is already closing.
    }

    this.logger.info({ workerId: this.workerId }, 'Worker stopped cleanly');
  }

  private cleanupSubscriptions(): void {
    if (this.unsubReady) {
      this.unsubReady();
      this.unsubReady = null;
    }
    if (this.unsubControl) {
      this.unsubControl();
      this.unsubControl = null;
    }
  }

  async triggerClaim(): Promise<void> {
    if (this.status !== 'running') {
      return;
    }
    if (this.claimInProgress) {
      this.claimRequested = true;
      if (this.activeClaimPromise) {
        await this.activeClaimPromise;
      }
      return;
    }

    this.claimInProgress = true;
    const run = (async () => {
      try {
        do {
          this.claimRequested = false;
          if (this.status !== 'running') {
            break;
          }
          const slotsFree = this.concurrency - this.activeLeases.size;
          if (slotsFree <= 0) {
            break;
          }

          const policies = await this.getPoliciesMap();
          if (this.status !== 'running') {
            break;
          }

          const excludedQueues: string[] = [];
          let minRetryMs = Infinity;

          for (const policy of policies.values()) {
            try {
              const check = await this.rateLimiter.peek(
                policy.queue,
                policy.maxPerWindow,
                policy.windowMs,
              );
              if (!check.allowed) {
                excludedQueues.push(policy.queue);
                minRetryMs = Math.min(minRetryMs, check.retryAfterMs);
              }
            } catch {
              // If Redis check fails transiently, don't block Postgres claiming.
            }
          }

          if (this.status !== 'running') {
            break;
          }

          if (minRetryMs < Infinity) {
            this.scheduleRateWakeup(minRetryMs);
          }

          const claimed = await this.repo.claimJobs({
            workerId: this.workerId,
            limit: slotsFree,
            leaseDurationMs: this.leaseDurationMs,
            queues: this.queues,
            excludedQueues,
          });

          const postClaimStatus = this.getStatus();
          if (postClaimStatus === 'dead' || postClaimStatus === 'stopped') {
            break;
          }

          let dispatchedCount = 0;
          for (const job of claimed) {
            const policy = policies.get(job.queue);
            if (policy && job.leaseToken) {
              try {
                const token = await this.rateLimiter.acquire(
                  job.queue,
                  policy.maxPerWindow,
                  policy.windowMs,
                );
                if (!token.allowed) {
                  await this.repo.releaseRateLimitedJob({
                    jobId: job.id,
                    workerId: this.workerId,
                    leaseToken: job.leaseToken,
                    retryAfterMs: token.retryAfterMs,
                  });
                  this.scheduleRateWakeup(token.retryAfterMs);
                  continue;
                }
              } catch {
                // Proceed on transient Redis failure.
              }
            }
            this.dispatchJob(job);
            dispatchedCount++;
          }

          if (
            dispatchedCount === slotsFree &&
            this.activeLeases.size < this.concurrency
          ) {
            this.claimRequested = true;
          }
        } while (this.claimRequested);
      } catch (err) {
        this.logger.error({ err }, 'Error during claim loop');
      } finally {
        this.claimInProgress = false;
        this.activeClaimPromise = null;
      }
    })();

    this.activeClaimPromise = run;
    await run;
  }

  private dispatchJob(job: JobRecord): void {
    if (!job.leaseToken) {
      return;
    }
    const abortController = new AbortController();
    const startedAtMs = Date.now();
    const leaseToken = job.leaseToken;

    const promise = this.executeJob(job, leaseToken, abortController, startedAtMs)
      .finally(() => {
        this.activeLeases.delete(job.id);
        if (this.status === 'running') {
          void this.triggerClaim();
        }
      });

    this.activeLeases.set(job.id, {
      job,
      leaseToken,
      abortController,
      promise,
      startedAtMs,
    });
  }

  private async executeJob(
    job: JobRecord,
    leaseToken: string,
    abortController: AbortController,
    startedAtMs: number,
  ): Promise<void> {
    await this.redis.publishEvent({
      kind: 'job.transition',
      jobId: job.id,
      queue: job.queue,
      type: job.type,
      fromState: job.staleRecoveries > 0 ? 'stale' : 'pending',
      toState: 'active',
      workerId: this.workerId,
      dagId: job.dagId,
      attempts: job.attempts,
      staleRecoveries: job.staleRecoveries,
      timestamp: new Date().toISOString(),
    });

    const handler = this.registry.resolve(job.type);

    try {
      const output = await handler(job, {
        workerId: this.workerId,
        signal: abortController.signal,
      });

      if (this.status === 'dead' || abortController.signal.aborted) {
        return;
      }

      const outcome = await this.repo.completeJob({
        jobId: job.id,
        workerId: this.workerId,
        leaseToken,
        result: output ?? { ok: true },
      });

      if (!outcome.job) {
        this.logger.warn(
          { jobId: job.id, workerId: this.workerId },
          'Skipped completion because lease fencing token was lost',
        );
        return;
      }

      const completed = outcome.job;
      await this.redis.publishEvent({
        kind: 'job.transition',
        jobId: completed.id,
        queue: completed.queue,
        type: completed.type,
        fromState: 'active',
        toState: 'completed',
        workerId: this.workerId,
        dagId: completed.dagId,
        attempts: completed.attempts,
        staleRecoveries: completed.staleRecoveries,
        durationMs: Date.now() - startedAtMs,
        timestamp: new Date().toISOString(),
      });

      for (const child of outcome.unlockedChildren) {
        await this.redis.publishJobReady(child.queue);
        await this.redis.publishEvent({
          kind: 'job.transition',
          jobId: child.id,
          queue: child.queue,
          type: child.type,
          fromState: 'waiting',
          toState: 'pending',
          dagId: child.dagId,
          timestamp: new Date().toISOString(),
        });
      }

      if (outcome.dagCompleted) {
        await this.redis.publishEvent({
          kind: 'dag.update',
          dagId: outcome.dagCompleted.dagId,
          name: outcome.dagCompleted.name,
          status: 'completed',
          timestamp: new Date().toISOString(),
        });
      }
    } catch (err) {
      if (this.status === 'dead' || abortController.signal.aborted) {
        return;
      }

      const errorMessage = err instanceof Error ? err.message : String(err);
      const outcome = await this.repo.failJob({
        job,
        workerId: this.workerId,
        leaseToken,
        errorMessage,
      });

      if (!outcome.job || !outcome.nextState) {
        this.logger.warn(
          { jobId: job.id, workerId: this.workerId },
          'Skipped fail transition because lease fencing token was lost',
        );
        return;
      }

      await this.redis.publishEvent({
        kind: 'job.transition',
        jobId: outcome.job.id,
        queue: outcome.job.queue,
        type: outcome.job.type,
        fromState: 'active',
        toState: outcome.nextState,
        workerId: this.workerId,
        dagId: outcome.job.dagId,
        attempts: outcome.job.attempts,
        staleRecoveries: outcome.job.staleRecoveries,
        durationMs: Date.now() - startedAtMs,
        error: errorMessage,
        timestamp: new Date().toISOString(),
      });
    }
  }

  async tickHeartbeat(): Promise<void> {
    if (this.status !== 'running' && this.status !== 'draining') {
      return;
    }
    try {
      await this.repo.upsertWorkerHeartbeat({
        workerId: this.workerId,
        status: this.status,
        hostname: this.hostname,
        concurrency: this.concurrency,
        activeJobs: this.activeLeases.size,
      });

      const activeEntries = Array.from(this.activeLeases.values()).map((e) => ({
        jobId: e.job.id,
        leaseToken: e.leaseToken,
      }));

      if (activeEntries.length > 0) {
        const renewedIds = await this.repo.extendLeases(
          this.workerId,
          activeEntries,
          this.leaseDurationMs,
        );
        for (const entry of activeEntries) {
          if (!renewedIds.has(entry.jobId)) {
            this.logger.warn(
              { jobId: entry.jobId, workerId: this.workerId },
              'Heartbeat failed to renew lease; aborting local execution',
            );
            this.activeLeases.get(entry.jobId)?.abortController.abort();
          }
        }
      }

      await this.redis.publishEvent({
        kind: 'worker.heartbeat',
        workerId: this.workerId,
        status: this.status,
        activeJobs: this.activeLeases.size,
        processedCount: 0,
        failedCount: 0,
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      this.logger.warn({ err }, 'Heartbeat tick failed');
    }
  }

  async tickReaper(): Promise<number> {
    if (this.status !== 'running') {
      return 0;
    }
    try {
      const reaped = await this.repo.reapExpiredLeases(
        this.workerId,
        100,
        Math.max(this.leaseDurationMs, this.heartbeatIntervalMs * 4),
      );
      for (const item of reaped) {
        await this.redis.publishEvent({
          kind: 'job.transition',
          jobId: item.job.id,
          queue: item.job.queue,
          type: item.job.type,
          fromState: 'active',
          toState: item.job.state,
          workerId: item.previousWorkerId,
          dagId: item.job.dagId,
          attempts: item.job.attempts,
          staleRecoveries: item.job.staleRecoveries,
          error: item.job.lastError,
          timestamp: new Date().toISOString(),
        });
        if (item.job.state === 'stale') {
          await this.redis.publishJobReady(item.job.queue);
        }
      }
      return reaped.length;
    } catch (err) {
      this.logger.warn({ err }, 'Reaper tick failed');
      return 0;
    }
  }
}
