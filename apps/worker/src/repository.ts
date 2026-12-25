import type { Pool } from 'pg';
import {
  calculateRetryDelayMs,
  mapJobRow,
  withTransaction,
  type JobRecord,
  type RawJobRow,
  type WorkerStatus,
} from '@leaseflow/shared';

export interface ReapedJobResult {
  job: JobRecord;
  previousWorkerId: string | null;
}

export interface FailJobOutcome {
  job: JobRecord | null;
  nextState: 'pending' | 'dlq' | null;
  retryDelayMs?: number;
}

export class WorkerRepository {
  constructor(private readonly pool: Pool) {}

  async upsertWorkerHeartbeat(params: {
    workerId: string;
    status: WorkerStatus;
    hostname: string;
    concurrency: number;
    activeJobs: number;
  }): Promise<void> {
    await this.pool.query(
      `
      INSERT INTO workers (
        worker_id, status, hostname, concurrency, active_jobs, last_heartbeat_at, stopped_at
      )
      VALUES ($1, $2, $3, $4, $5, NOW(), NULL)
      ON CONFLICT (worker_id) DO UPDATE
      SET
        status = EXCLUDED.status,
        hostname = EXCLUDED.hostname,
        concurrency = EXCLUDED.concurrency,
        active_jobs = EXCLUDED.active_jobs,
        last_heartbeat_at = NOW(),
        stopped_at = CASE WHEN EXCLUDED.status IN ('stopped', 'dead') THEN NOW() ELSE NULL END;
      `,
      [
        params.workerId,
        params.status,
        params.hostname,
        params.concurrency,
        params.activeJobs,
      ],
    );
  }

  async setWorkerStatus(
    workerId: string,
    status: WorkerStatus,
    activeJobs = 0,
  ): Promise<void> {
    await this.pool.query(
      `
      UPDATE workers
      SET
        status = $2,
        active_jobs = $3,
        stopped_at = CASE WHEN $2 IN ('stopped', 'dead') THEN NOW() ELSE NULL END,
        last_heartbeat_at = CASE WHEN $2 = 'running' THEN NOW() ELSE last_heartbeat_at END
      WHERE worker_id = $1;
      `,
      [workerId, status, activeJobs],
    );
  }

  async claimJobs(params: {
    workerId: string;
    limit: number;
    leaseDurationMs: number;
    queues?: string[];
  }): Promise<JobRecord[]> {
    const queueFilter =
      params.queues && params.queues.length > 0 ? params.queues : null;

    return withTransaction(this.pool, async (client) => {
      const { rows } = await client.query<RawJobRow>(
        `
        WITH candidate AS (
          SELECT id
          FROM jobs
          WHERE state IN ('pending', 'stale')
            AND available_at <= NOW()
            AND ($3::text[] IS NULL OR queue = ANY($3::text[]))
          ORDER BY
            CASE WHEN state = 'stale' THEN 0 ELSE 1 END,
            priority DESC,
            available_at ASC,
            created_at ASC
          FOR UPDATE SKIP LOCKED
          LIMIT $1
        )
        UPDATE jobs j
        SET
          state = 'active',
          locked_by = $2,
          lease_token = gen_random_uuid(),
          lease_expires_at = NOW() + ($4 * INTERVAL '1 millisecond'),
          attempts = j.attempts + 1,
          started_at = COALESCE(j.started_at, NOW()),
          updated_at = NOW()
        FROM candidate
        WHERE j.id = candidate.id
        RETURNING j.*;
        `,
        [params.limit, params.workerId, queueFilter, params.leaseDurationMs],
      );

      if (rows.length === 0) {
        return [];
      }

      const jobs = rows.map(mapJobRow);
      for (const job of jobs) {
        await client.query(
          `
          INSERT INTO job_events (job_id, event_type, worker_id, details)
          VALUES ($1, 'claimed', $2, $3::jsonb);
          `,
          [
            job.id,
            params.workerId,
            JSON.stringify({
              attempt: job.attempts,
              leaseToken: job.leaseToken,
              staleRecoveries: job.staleRecoveries,
            }),
          ],
        );
      }

      return jobs;
    });
  }

  async extendLeases(
    workerId: string,
    leases: Array<{ jobId: string; leaseToken: string }>,
    leaseDurationMs: number,
  ): Promise<Set<string>> {
    if (leases.length === 0) {
      return new Set();
    }

    const jobIds = leases.map((l) => l.jobId);
    const tokens = leases.map((l) => l.leaseToken);

    const { rows } = await this.pool.query<{ id: string }>(
      `
      UPDATE jobs j
      SET
        lease_expires_at = NOW() + ($2 * INTERVAL '1 millisecond'),
        updated_at = NOW()
      FROM UNNEST($3::uuid[], $4::uuid[]) AS l(job_id, token)
      WHERE j.id = l.job_id
        AND j.state = 'active'
        AND j.locked_by = $1
        AND j.lease_token = l.token
      RETURNING j.id;
      `,
      [workerId, leaseDurationMs, jobIds, tokens],
    );

    return new Set(rows.map((r) => r.id));
  }

  async completeJob(params: {
    jobId: string;
    workerId: string;
    leaseToken: string;
    result: Record<string, unknown>;
  }): Promise<JobRecord | null> {
    return withTransaction(this.pool, async (client) => {
      const { rows } = await client.query<RawJobRow>(
        `
        UPDATE jobs
        SET
          state = 'completed',
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          completed_at = NOW(),
          result = $4::jsonb,
          last_error = NULL,
          updated_at = NOW()
        WHERE id = $1
          AND state = 'active'
          AND locked_by = $2
          AND lease_token = $3
        RETURNING *;
        `,
        [
          params.jobId,
          params.workerId,
          params.leaseToken,
          JSON.stringify(params.result),
        ],
      );

      const row = rows[0];
      if (!row) {
        return null;
      }

      const job = mapJobRow(row);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, worker_id, details)
        VALUES ($1, 'completed', $2, $3::jsonb);
        `,
        [job.id, params.workerId, JSON.stringify({ attempt: job.attempts })],
      );

      await client.query(
        `
        UPDATE workers
        SET processed_count = processed_count + 1
        WHERE worker_id = $1;
        `,
        [params.workerId],
      );

      return job;
    });
  }

  async failJob(params: {
    job: JobRecord;
    workerId: string;
    leaseToken: string;
    errorMessage: string;
  }): Promise<FailJobOutcome> {
    return withTransaction(this.pool, async (client) => {
      const canRetry = params.job.attempts < params.job.maxAttempts;

      if (canRetry) {
        const retryDelayMs = calculateRetryDelayMs(params.job.attempts, {
          baseDelayMs: params.job.backoffBaseMs,
        });
        const { rows } = await client.query<RawJobRow>(
          `
          UPDATE jobs
          SET
            state = 'pending',
            locked_by = NULL,
            lease_token = NULL,
            lease_expires_at = NULL,
            available_at = NOW() + ($4 * INTERVAL '1 millisecond'),
            last_error = $5,
            updated_at = NOW()
          WHERE id = $1
            AND state = 'active'
            AND locked_by = $2
            AND lease_token = $3
          RETURNING *;
          `,
          [
            params.job.id,
            params.workerId,
            params.leaseToken,
            retryDelayMs,
            params.errorMessage,
          ],
        );
        const row = rows[0];
        if (!row) {
          return { job: null, nextState: null };
        }
        const job = mapJobRow(row);
        await client.query(
          `
          INSERT INTO job_events (job_id, event_type, worker_id, details)
          VALUES ($1, 'requeued', $2, $3::jsonb);
          `,
          [
            job.id,
            params.workerId,
            JSON.stringify({
              attempt: job.attempts,
              retryDelayMs,
              error: params.errorMessage,
            }),
          ],
        );
        await client.query(
          `
          UPDATE workers
          SET failed_count = failed_count + 1
          WHERE worker_id = $1;
          `,
          [params.workerId],
        );
        return { job, nextState: 'pending', retryDelayMs };
      }

      const { rows } = await client.query<RawJobRow>(
        `
        UPDATE jobs
        SET
          state = 'dlq',
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          dead_lettered_at = NOW(),
          last_error = $4,
          updated_at = NOW()
        WHERE id = $1
          AND state = 'active'
          AND locked_by = $2
          AND lease_token = $3
        RETURNING *;
        `,
        [params.job.id, params.workerId, params.leaseToken, params.errorMessage],
      );

      const row = rows[0];
      if (!row) {
        return { job: null, nextState: null };
      }
      const job = mapJobRow(row);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, worker_id, details)
        VALUES ($1, 'dlq', $2, $3::jsonb);
        `,
        [
          job.id,
          params.workerId,
          JSON.stringify({
            attempts: job.attempts,
            maxAttempts: job.maxAttempts,
            error: params.errorMessage,
          }),
        ],
      );
      await client.query(
        `
        UPDATE workers
        SET failed_count = failed_count + 1
        WHERE worker_id = $1;
        `,
        [params.workerId],
      );
      return { job, nextState: 'dlq' };
    });
  }

  async reapExpiredLeases(
    reaperWorkerId: string,
    limit = 100,
    deadWorkerTimeoutMs = 10_000,
  ): Promise<ReapedJobResult[]> {
    return withTransaction(this.pool, async (client) => {
      const { rows } = await client.query<
        RawJobRow & { previous_worker_id: string | null }
      >(
        `
        WITH expired AS (
          SELECT id, locked_by
          FROM jobs
          WHERE state = 'active'
            AND lease_expires_at < NOW()
          ORDER BY lease_expires_at ASC
          FOR UPDATE SKIP LOCKED
          LIMIT $1
        )
        UPDATE jobs j
        SET
          state = CASE WHEN j.attempts >= j.max_attempts THEN 'dlq' ELSE 'stale' END,
          locked_by = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          dead_lettered_at = CASE
            WHEN j.attempts >= j.max_attempts THEN NOW()
            ELSE j.dead_lettered_at
          END,
          stale_recoveries = CASE
            WHEN j.attempts < j.max_attempts THEN j.stale_recoveries + 1
            ELSE j.stale_recoveries
          END,
          last_error = CASE
            WHEN j.attempts >= j.max_attempts THEN 'Max attempts exceeded after worker lease expiration'
            ELSE 'Lease expired: worker heartbeat lost'
          END,
          updated_at = NOW()
        FROM expired
        WHERE j.id = expired.id
        RETURNING j.*, expired.locked_by AS previous_worker_id;
        `,
        [limit],
      );

      const results: ReapedJobResult[] = [];
      for (const row of rows) {
        const job = mapJobRow(row);
        const eventType = job.state === 'dlq' ? 'dlq' : 'stale';
        await client.query(
          `
          INSERT INTO job_events (job_id, event_type, worker_id, details)
          VALUES ($1, $2, $3, $4::jsonb);
          `,
          [
            job.id,
            eventType,
            reaperWorkerId,
            JSON.stringify({
              previousWorkerId: row.previous_worker_id,
              attempts: job.attempts,
              staleRecoveries: job.staleRecoveries,
            }),
          ],
        );
        results.push({
          job,
          previousWorkerId: row.previous_worker_id,
        });
      }

      await client.query(
        `
        UPDATE workers
        SET status = 'dead'
        WHERE status = 'running'
          AND last_heartbeat_at < NOW() - ($1 * INTERVAL '1 millisecond');
        `,
        [deadWorkerTimeoutMs],
      );

      return results;
    });
  }
}
