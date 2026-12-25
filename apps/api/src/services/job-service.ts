import type { Pool } from 'pg';
import {
  mapJobEventRow,
  mapJobRow,
  mapWorkerRow,
  withTransaction,
  type EnqueueJobInput,
  type EnqueueJobResult,
  type JobEventRecord,
  type JobRecord,
  type JobState,
  type QueueStats,
  type RawJobEventRow,
  type RawJobRow,
  type RawWorkerRow,
  type RedisCoordinator,
  type WorkerRecord,
} from '@leaseflow/shared';

const UUID_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export class NotFoundError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NotFoundError';
  }
}

export class ConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ConflictError';
  }
}

export class ValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

export function assertUuid(value: string, label = 'id'): void {
  if (!UUID_REGEX.test(value)) {
    throw new ValidationError(`Invalid UUID for ${label}: ${value}`);
  }
}

export class JobService {
  constructor(
    private readonly pool: Pool,
    private readonly redis: RedisCoordinator,
  ) {}

  async enqueue(input: EnqueueJobInput): Promise<EnqueueJobResult> {
    if (!input.type || typeof input.type !== 'string' || !input.type.trim()) {
      throw new ValidationError('Job type is required');
    }

    const queue = (input.queue ?? 'default').trim() || 'default';
    const type = input.type.trim();
    const payload = input.payload ?? {};
    const priority = Number.isInteger(input.priority) ? input.priority! : 0;
    const maxAttempts = Math.max(1, Math.trunc(input.maxAttempts ?? 3));
    const backoffBaseMs = Math.max(0, Math.trunc(input.backoffBaseMs ?? 500));
    const delayMs = Math.max(0, Math.trunc(input.delayMs ?? 0));
    const idempotencyKey =
      input.idempotencyKey && input.idempotencyKey.trim().length > 0
        ? input.idempotencyKey.trim()
        : null;

    const result = await withTransaction(this.pool, async (client) => {
      const insertRes = await client.query<RawJobRow>(
        `
        INSERT INTO jobs (
          queue, type, payload, priority, max_attempts, backoff_base_ms,
          idempotency_key, available_at
        )
        VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, NOW() + ($8 * INTERVAL '1 millisecond'))
        ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL
        DO NOTHING
        RETURNING *;
        `,
        [
          queue,
          type,
          JSON.stringify(payload),
          priority,
          maxAttempts,
          backoffBaseMs,
          idempotencyKey,
          delayMs,
        ],
      );

      if (insertRes.rows[0]) {
        const job = mapJobRow(insertRes.rows[0]);
        await client.query(
          `
          INSERT INTO job_events (job_id, event_type, details)
          VALUES ($1, 'enqueued', $2::jsonb);
          `,
          [job.id, JSON.stringify({ queue, type, idempotencyKey })],
        );
        return { job, deduplicated: false };
      }

      if (!idempotencyKey) {
        throw new Error('Failed to insert job row');
      }

      const existingRes = await client.query<RawJobRow>(
        'SELECT * FROM jobs WHERE idempotency_key = $1;',
        [idempotencyKey],
      );
      const existingRow = existingRes.rows[0];
      if (!existingRow) {
        throw new Error(`Idempotent job lookup failed for key ${idempotencyKey}`);
      }

      const job = mapJobRow(existingRow);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, details)
        VALUES ($1, 'deduplicated', $2::jsonb);
        `,
        [job.id, JSON.stringify({ idempotencyKey })],
      );
      return { job, deduplicated: true };
    });

    if (!result.deduplicated) {
      if (delayMs === 0) {
        await this.redis.publishJobReady(result.job.queue);
      }
      await this.redis.publishEvent({
        kind: 'job.transition',
        jobId: result.job.id,
        queue: result.job.queue,
        type: result.job.type,
        fromState: null,
        toState: result.job.state,
        attempts: result.job.attempts,
        timestamp: new Date().toISOString(),
      });
    }

    return result;
  }

  async getStats(): Promise<QueueStats> {
    const { rows } = await this.pool.query<{
      pending: string;
      active: string;
      stale: string;
      completed: string;
      failed: string;
      dlq: string;
      total: string;
    }>(`
      SELECT
        COUNT(*) FILTER (WHERE state = 'pending') AS pending,
        COUNT(*) FILTER (WHERE state = 'active') AS active,
        COUNT(*) FILTER (WHERE state = 'stale') AS stale,
        COUNT(*) FILTER (WHERE state = 'completed') AS completed,
        COUNT(*) FILTER (WHERE state = 'failed') AS failed,
        COUNT(*) FILTER (WHERE state = 'dlq') AS dlq,
        COUNT(*) AS total
      FROM jobs;
    `);
    const row = rows[0];
    return {
      pending: Number(row?.pending ?? 0),
      active: Number(row?.active ?? 0),
      stale: Number(row?.stale ?? 0),
      completed: Number(row?.completed ?? 0),
      failed: Number(row?.failed ?? 0),
      dlq: Number(row?.dlq ?? 0),
      total: Number(row?.total ?? 0),
    };
  }

  async listJobs(filters: {
    state?: JobState;
    queue?: string;
    limit?: number;
    offset?: number;
  }): Promise<{ jobs: JobRecord[]; stats: QueueStats }> {
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (filters.state) {
      params.push(filters.state);
      conditions.push(`state = $${params.length}`);
    }
    if (filters.queue) {
      params.push(filters.queue);
      conditions.push(`queue = $${params.length}`);
    }

    const limit = Math.min(200, Math.max(1, filters.limit ?? 50));
    const offset = Math.max(0, filters.offset ?? 0);
    params.push(limit, offset);

    const whereClause =
      conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    const sql = `
      SELECT *
      FROM jobs
      ${whereClause}
      ORDER BY created_at DESC
      LIMIT $${params.length - 1}
      OFFSET $${params.length};
    `;

    const [{ rows }, stats] = await Promise.all([
      this.pool.query<RawJobRow>(sql, params),
      this.getStats(),
    ]);

    return {
      jobs: rows.map(mapJobRow),
      stats,
    };
  }

  async getJobWithEvents(
    id: string,
  ): Promise<{ job: JobRecord; events: JobEventRecord[] }> {
    assertUuid(id, 'jobId');
    const [jobRes, eventsRes] = await Promise.all([
      this.pool.query<RawJobRow>('SELECT * FROM jobs WHERE id = $1;', [id]),
      this.pool.query<RawJobEventRow>(
        'SELECT * FROM job_events WHERE job_id = $1 ORDER BY created_at ASC, id ASC;',
        [id],
      ),
    ]);

    const row = jobRes.rows[0];
    if (!row) {
      throw new NotFoundError(`Job ${id} not found`);
    }

    return {
      job: mapJobRow(row),
      events: eventsRes.rows.map(mapJobEventRow),
    };
  }

  async retryJob(id: string): Promise<JobRecord> {
    assertUuid(id, 'jobId');
    const { job, previousState } = await withTransaction(this.pool, async (client) => {
      const existing = await client.query<{ state: JobState }>(
        'SELECT state FROM jobs WHERE id = $1 FOR UPDATE;',
        [id],
      );
      const current = existing.rows[0];
      if (!current) {
        throw new NotFoundError(`Job ${id} not found`);
      }
      if (current.state !== 'failed' && current.state !== 'dlq') {
        throw new ConflictError(
          `Cannot retry job in state '${current.state}'; only 'failed' or 'dlq' jobs can be retried`,
        );
      }

      const updated = await client.query<RawJobRow>(
        `
        UPDATE jobs
        SET
          state = 'pending',
          attempts = 0,
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          dead_lettered_at = NULL,
          available_at = NOW(),
          last_error = NULL,
          updated_at = NOW()
        WHERE id = $1
        RETURNING *;
        `,
        [id],
      );

      const mapped = mapJobRow(updated.rows[0]!);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, details)
        VALUES ($1, $2, $3::jsonb);
        `,
        [
          mapped.id,
          current.state === 'dlq' ? 'replayed' : 'requeued',
          JSON.stringify({ fromState: current.state }),
        ],
      );
      return { job: mapped, previousState: current.state };
    });

    await this.redis.publishJobReady(job.queue);
    await this.redis.publishEvent({
      kind: 'job.transition',
      jobId: job.id,
      queue: job.queue,
      type: job.type,
      fromState: previousState,
      toState: 'pending',
      attempts: job.attempts,
      timestamp: new Date().toISOString(),
    });

    return job;
  }

  async cancelJob(id: string): Promise<JobRecord> {
    assertUuid(id, 'jobId');
    const { job, previousState } = await withTransaction(this.pool, async (client) => {
      const existing = await client.query<{ state: JobState }>(
        'SELECT state FROM jobs WHERE id = $1 FOR UPDATE;',
        [id],
      );
      const current = existing.rows[0];
      if (!current) {
        throw new NotFoundError(`Job ${id} not found`);
      }
      if (current.state !== 'pending' && current.state !== 'stale') {
        throw new ConflictError(
          `Cannot cancel job in state '${current.state}'; only 'pending' or 'stale' jobs can be cancelled`,
        );
      }

      const updated = await client.query<RawJobRow>(
        `
        UPDATE jobs
        SET
          state = 'failed',
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          last_error = 'Cancelled via API',
          updated_at = NOW()
        WHERE id = $1
        RETURNING *;
        `,
        [id],
      );

      const mapped = mapJobRow(updated.rows[0]!);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, details)
        VALUES ($1, 'cancelled', $2::jsonb);
        `,
        [mapped.id, JSON.stringify({ fromState: current.state })],
      );
      return { job: mapped, previousState: current.state };
    });

    await this.redis.publishEvent({
      kind: 'job.transition',
      jobId: job.id,
      queue: job.queue,
      type: job.type,
      fromState: previousState,
      toState: 'failed',
      error: job.lastError,
      timestamp: new Date().toISOString(),
    });

    return job;
  }

  async listDlq(limit = 50, offset = 0): Promise<JobRecord[]> {
    const safeLimit = Math.min(200, Math.max(1, limit));
    const safeOffset = Math.max(0, offset);
    const { rows } = await this.pool.query<RawJobRow>(
      `
      SELECT *
      FROM jobs
      WHERE state = 'dlq'
      ORDER BY dead_lettered_at DESC NULLS LAST, updated_at DESC
      LIMIT $1 OFFSET $2;
      `,
      [safeLimit, safeOffset],
    );
    return rows.map(mapJobRow);
  }

  async replayDlq(id: string): Promise<JobRecord> {
    assertUuid(id, 'jobId');
    const job = await withTransaction(this.pool, async (client) => {
      const existing = await client.query<{ state: JobState }>(
        'SELECT state FROM jobs WHERE id = $1 FOR UPDATE;',
        [id],
      );
      const current = existing.rows[0];
      if (!current) {
        throw new NotFoundError(`Job ${id} not found`);
      }
      if (current.state !== 'dlq') {
        throw new ConflictError(
          `Job ${id} is in state '${current.state}', not 'dlq'`,
        );
      }

      const updated = await client.query<RawJobRow>(
        `
        UPDATE jobs
        SET
          state = 'pending',
          attempts = 0,
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          dead_lettered_at = NULL,
          available_at = NOW(),
          last_error = NULL,
          updated_at = NOW()
        WHERE id = $1
        RETURNING *;
        `,
        [id],
      );

      const mapped = mapJobRow(updated.rows[0]!);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, details)
        VALUES ($1, 'replayed', '{"fromState":"dlq"}'::jsonb);
        `,
        [mapped.id],
      );
      return mapped;
    });

    await this.redis.publishJobReady(job.queue);
    await this.redis.publishEvent({
      kind: 'job.transition',
      jobId: job.id,
      queue: job.queue,
      type: job.type,
      fromState: 'dlq',
      toState: 'pending',
      attempts: job.attempts,
      timestamp: new Date().toISOString(),
    });

    return job;
  }

  async listWorkers(): Promise<WorkerRecord[]> {
    const { rows } = await this.pool.query<RawWorkerRow>(
      'SELECT * FROM workers ORDER BY worker_id ASC;',
    );
    return rows.map(mapWorkerRow);
  }
}
