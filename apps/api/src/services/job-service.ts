import type { Pool } from 'pg';
import {
  DagValidationError,
  mapDagEdgeRow,
  mapDagRow,
  mapJobEventRow,
  mapJobRow,
  mapQueuePolicyRow,
  mapWorkerRow,
  validateAndToposortDag,
  withTransaction,
  type CreateDagInput,
  type DagEdgeRecord,
  type DagRecord,
  type EnqueueJobInput,
  type EnqueueJobResult,
  type JobEventRecord,
  type JobRecord,
  type JobState,
  type QueuePolicy,
  type QueueStats,
  type RawDagEdgeRow,
  type RawDagRow,
  type RawJobEventRow,
  type RawJobRow,
  type RawQueuePolicyRow,
  type RawWorkerRow,
  type RedisCoordinator,
  type ThroughputMetrics,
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

export interface DashboardSnapshot {
  stats: QueueStats;
  metrics: ThroughputMetrics;
  workers: WorkerRecord[];
  recentJobs: JobRecord[];
  dags: Array<{
    dag: DagRecord;
    nodes: JobRecord[];
    edges: DagEdgeRecord[];
  }>;
  policies: QueuePolicy[];
  timestamp: string;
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

  async enqueueBulk(inputs: EnqueueJobInput[]): Promise<JobRecord[]> {
    if (inputs.length === 0) {
      return [];
    }

    const jobs = await withTransaction(this.pool, async (client) => {
      const queues: string[] = [];
      const types: string[] = [];
      const payloads: string[] = [];
      const priorities: number[] = [];
      const maxAttemptsArr: number[] = [];
      const backoffArr: number[] = [];

      for (const item of inputs) {
        queues.push((item.queue ?? 'default').trim() || 'default');
        types.push(item.type.trim());
        payloads.push(JSON.stringify(item.payload ?? {}));
        priorities.push(Number.isInteger(item.priority) ? item.priority! : 0);
        maxAttemptsArr.push(Math.max(1, Math.trunc(item.maxAttempts ?? 3)));
        backoffArr.push(Math.max(0, Math.trunc(item.backoffBaseMs ?? 500)));
      }

      const { rows } = await client.query<RawJobRow>(
        `
        INSERT INTO jobs (queue, type, payload, priority, max_attempts, backoff_base_ms)
        SELECT
          q,
          t,
          p::jsonb,
          pr,
          ma,
          bb
        FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int[], $5::int[], $6::int[])
          AS v(q, t, p, pr, ma, bb)
        RETURNING *;
        `,
        [queues, types, payloads, priorities, maxAttemptsArr, backoffArr],
      );

      const inserted = rows.map(mapJobRow);
      await client.query(
        `
        INSERT INTO job_events (job_id, event_type, details)
        SELECT id, 'enqueued', jsonb_build_object('queue', queue, 'type', type, 'bulk', true)
        FROM UNNEST($1::uuid[]) AS u(id)
        JOIN jobs USING (id);
        `,
        [inserted.map((j) => j.id)],
      );
      return inserted;
    });

    const distinctQueues = new Set(jobs.map((j) => j.queue));
    await Promise.all(
      Array.from(distinctQueues).map((q) => this.redis.publishJobReady(q)),
    );
    return jobs;
  }

  async createDag(input: CreateDagInput): Promise<{
    dag: DagRecord;
    nodes: JobRecord[];
    edges: DagEdgeRecord[];
  }> {
    if (!input.name || typeof input.name !== 'string' || !input.name.trim()) {
      throw new ValidationError('DAG name is required');
    }

    let plan;
    try {
      plan = validateAndToposortDag(input.nodes);
    } catch (err) {
      if (err instanceof DagValidationError) {
        throw new ValidationError(err.message);
      }
      throw err;
    }

    const { dag, nodes, edges } = await withTransaction(
      this.pool,
      async (client) => {
        const dagRes = await client.query<RawDagRow>(
          `
          INSERT INTO dags (name, total_nodes)
          VALUES ($1, $2)
          RETURNING *;
          `,
          [input.name.trim(), plan.order.length],
        );
        const dagRecord = mapDagRow(dagRes.rows[0]!);

        const keyToJob = new Map<string, JobRecord>();
        const insertedJobs: JobRecord[] = [];

        for (const key of plan.order) {
          const node = plan.nodeMap.get(key)!;
          const depsCount = plan.inDegree.get(key) ?? 0;
          const initialState: JobState = depsCount === 0 ? 'pending' : 'waiting';
          const queue = (node.queue ?? 'default').trim() || 'default';

          const jobRes = await client.query<RawJobRow>(
            `
            INSERT INTO jobs (
              queue, type, payload, state, priority, max_attempts, backoff_base_ms,
              dag_id, dag_node_key, pending_deps
            )
            VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $10)
            RETURNING *;
            `,
            [
              queue,
              node.type.trim(),
              JSON.stringify(node.payload ?? {}),
              initialState,
              Number.isInteger(node.priority) ? node.priority! : 0,
              Math.max(1, Math.trunc(node.maxAttempts ?? 3)),
              Math.max(0, Math.trunc(node.backoffBaseMs ?? 500)),
              dagRecord.id,
              key,
              depsCount,
            ],
          );

          const mapped = mapJobRow(jobRes.rows[0]!);
          keyToJob.set(key, mapped);
          insertedJobs.push(mapped);

          await client.query(
            `
            INSERT INTO job_events (job_id, event_type, details)
            VALUES ($1, 'enqueued', $2::jsonb);
            `,
            [
              mapped.id,
              JSON.stringify({
                dagId: dagRecord.id,
                dagNodeKey: key,
                pendingDeps: depsCount,
              }),
            ],
          );
        }

        const insertedEdges: DagEdgeRecord[] = [];
        for (const edge of plan.edges) {
          const parentJob = keyToJob.get(edge.from)!;
          const childJob = keyToJob.get(edge.to)!;
          await client.query(
            `
            INSERT INTO job_dependencies (parent_job_id, child_job_id)
            VALUES ($1, $2);
            `,
            [parentJob.id, childJob.id],
          );
          insertedEdges.push({
            parentJobId: parentJob.id,
            childJobId: childJob.id,
          });
        }

        return { dag: dagRecord, nodes: insertedJobs, edges: insertedEdges };
      },
    );

    const readyQueues = new Set(
      nodes.filter((n) => n.state === 'pending').map((n) => n.queue),
    );
    await Promise.all([
      ...Array.from(readyQueues).map((q) => this.redis.publishJobReady(q)),
      this.redis.publishEvent({
        kind: 'dag.update',
        dagId: dag.id,
        name: dag.name,
        status: dag.status,
        timestamp: new Date().toISOString(),
      }),
    ]);

    return { dag, nodes, edges };
  }

  async listDags(limit = 20): Promise<
    Array<{ dag: DagRecord; nodes: JobRecord[]; edges: DagEdgeRecord[] }>
  > {
    const safeLimit = Math.min(50, Math.max(1, limit));
    const { rows: dagRows } = await this.pool.query<RawDagRow>(
      'SELECT * FROM dags ORDER BY created_at DESC LIMIT $1;',
      [safeLimit],
    );
    if (dagRows.length === 0) {
      return [];
    }

    const dagIds = dagRows.map((d) => d.id);
    const [nodesRes, edgesRes] = await Promise.all([
      this.pool.query<RawJobRow>(
        'SELECT * FROM jobs WHERE dag_id = ANY($1::uuid[]) ORDER BY created_at ASC;',
        [dagIds],
      ),
      this.pool.query<RawDagEdgeRow>(
        `
        SELECT jd.parent_job_id, jd.child_job_id
        FROM job_dependencies jd
        JOIN jobs j ON j.id = jd.parent_job_id
        WHERE j.dag_id = ANY($1::uuid[]);
        `,
        [dagIds],
      ),
    ]);

    const nodesByDag = new Map<string, JobRecord[]>();
    const jobToDag = new Map<string, string>();
    for (const row of nodesRes.rows) {
      const job = mapJobRow(row);
      if (job.dagId) {
        jobToDag.set(job.id, job.dagId);
        const list = nodesByDag.get(job.dagId) ?? [];
        list.push(job);
        nodesByDag.set(job.dagId, list);
      }
    }

    const edgesByDag = new Map<string, DagEdgeRecord[]>();
    for (const row of edgesRes.rows) {
      const edge = mapDagEdgeRow(row);
      const dagId = jobToDag.get(edge.parentJobId);
      if (dagId) {
        const list = edgesByDag.get(dagId) ?? [];
        list.push(edge);
        edgesByDag.set(dagId, list);
      }
    }

    return dagRows.map((d) => ({
      dag: mapDagRow(d),
      nodes: nodesByDag.get(d.id) ?? [],
      edges: edgesByDag.get(d.id) ?? [],
    }));
  }

  async getDagById(id: string): Promise<{
    dag: DagRecord;
    nodes: JobRecord[];
    edges: DagEdgeRecord[];
  }> {
    assertUuid(id, 'dagId');
    const [dagRes, nodesRes, edgesRes] = await Promise.all([
      this.pool.query<RawDagRow>('SELECT * FROM dags WHERE id = $1;', [id]),
      this.pool.query<RawJobRow>(
        'SELECT * FROM jobs WHERE dag_id = $1 ORDER BY created_at ASC;',
        [id],
      ),
      this.pool.query<RawDagEdgeRow>(
        `
        SELECT jd.parent_job_id, jd.child_job_id
        FROM job_dependencies jd
        JOIN jobs j ON j.id = jd.parent_job_id
        WHERE j.dag_id = $1;
        `,
        [id],
      ),
    ]);

    const dagRow = dagRes.rows[0];
    if (!dagRow) {
      throw new NotFoundError(`DAG ${id} not found`);
    }

    return {
      dag: mapDagRow(dagRow),
      nodes: nodesRes.rows.map(mapJobRow),
      edges: edgesRes.rows.map(mapDagEdgeRow),
    };
  }

  async listQueuePolicies(): Promise<QueuePolicy[]> {
    const { rows } = await this.pool.query<RawQueuePolicyRow>(
      'SELECT * FROM queue_policies ORDER BY queue ASC;',
    );
    return rows.map(mapQueuePolicyRow);
  }

  async upsertQueuePolicy(
    queue: string,
    maxPerWindow: number,
    windowMs: number,
  ): Promise<QueuePolicy> {
    const cleanQueue = queue.trim();
    if (!cleanQueue) {
      throw new ValidationError('Queue name is required');
    }
    if (!Number.isFinite(maxPerWindow) || maxPerWindow < 1) {
      throw new ValidationError('maxPerWindow must be >= 1');
    }
    if (!Number.isFinite(windowMs) || windowMs < 50) {
      throw new ValidationError('windowMs must be >= 50');
    }

    const { rows } = await this.pool.query<RawQueuePolicyRow>(
      `
      INSERT INTO queue_policies (queue, max_per_window, window_ms, updated_at)
      VALUES ($1, $2, $3, NOW())
      ON CONFLICT (queue) DO UPDATE
      SET
        max_per_window = EXCLUDED.max_per_window,
        window_ms = EXCLUDED.window_ms,
        updated_at = NOW()
      RETURNING *;
      `,
      [cleanQueue, Math.trunc(maxPerWindow), Math.trunc(windowMs)],
    );
    return mapQueuePolicyRow(rows[0]!);
  }

  async deleteQueuePolicy(queue: string): Promise<void> {
    await this.pool.query('DELETE FROM queue_policies WHERE queue = $1;', [
      queue.trim(),
    ]);
  }

  async getStats(): Promise<QueueStats> {
    const { rows } = await this.pool.query<{
      waiting: string;
      pending: string;
      active: string;
      stale: string;
      completed: string;
      failed: string;
      dlq: string;
      total: string;
    }>(`
      SELECT
        COUNT(*) FILTER (WHERE state = 'waiting') AS waiting,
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
      waiting: Number(row?.waiting ?? 0),
      pending: Number(row?.pending ?? 0),
      active: Number(row?.active ?? 0),
      stale: Number(row?.stale ?? 0),
      completed: Number(row?.completed ?? 0),
      failed: Number(row?.failed ?? 0),
      dlq: Number(row?.dlq ?? 0),
      total: Number(row?.total ?? 0),
    };
  }

  async getMetrics(): Promise<ThroughputMetrics> {
    const { rows } = await this.pool.query<{
      completed_10s: number;
      completed_60s: number;
      avg_ms: number;
      p95_ms: number;
      stale_recoveries_total: number;
    }>(`
      SELECT
        COUNT(*) FILTER (
          WHERE state = 'completed' AND completed_at >= NOW() - INTERVAL '10 seconds'
        )::int AS completed_10s,
        COUNT(*) FILTER (
          WHERE state = 'completed' AND completed_at >= NOW() - INTERVAL '60 seconds'
        )::int AS completed_60s,
        COALESCE(
          AVG(EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000)
            FILTER (
              WHERE state = 'completed'
                AND started_at IS NOT NULL
                AND completed_at IS NOT NULL
                AND completed_at >= NOW() - INTERVAL '60 seconds'
            ),
          0
        )::float AS avg_ms,
        COALESCE(
          percentile_cont(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000
          ) FILTER (
            WHERE state = 'completed'
              AND started_at IS NOT NULL
              AND completed_at IS NOT NULL
              AND completed_at >= NOW() - INTERVAL '60 seconds'
          ),
          0
        )::float AS p95_ms,
        COALESCE(SUM(stale_recoveries), 0)::int AS stale_recoveries_total
      FROM jobs;
    `);

    const row = rows[0];
    const completedLast10s = Number(row?.completed_10s ?? 0);
    return {
      completedLast10s,
      completedLast60s: Number(row?.completed_60s ?? 0),
      jobsPerSecond: Number((completedLast10s / 10).toFixed(1)),
      avgDurationMs: Math.round(Number(row?.avg_ms ?? 0)),
      p95DurationMs: Math.round(Number(row?.p95_ms ?? 0)),
      staleRecoveriesTotal: Number(row?.stale_recoveries_total ?? 0),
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
      if (
        current.state !== 'pending' &&
        current.state !== 'stale' &&
        current.state !== 'waiting'
      ) {
        throw new ConflictError(
          `Cannot cancel job in state '${current.state}'; only 'waiting', 'pending', or 'stale' jobs can be cancelled`,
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

  async getDashboardSnapshot(): Promise<DashboardSnapshot> {
    const [stats, metrics, workers, recentJobsRes, dags, policies] =
      await Promise.all([
        this.getStats(),
        this.getMetrics(),
        this.listWorkers(),
        this.listJobs({ limit: 80 }),
        this.listDags(6),
        this.listQueuePolicies(),
      ]);

    return {
      stats,
      metrics,
      workers,
      recentJobs: recentJobsRes.jobs,
      dags,
      policies,
      timestamp: new Date().toISOString(),
    };
  }

  async createSampleOrderDag(): Promise<{
    dag: DagRecord;
    nodes: JobRecord[];
    edges: DagEdgeRecord[];
  }> {
    return this.createDag({
      name: `Order Fulfillment #${Math.floor(1000 + Math.random() * 9000)}`,
      nodes: [
        {
          key: 'validate_order',
          type: 'order.validate',
          queue: 'orders',
          payload: { delayMs: 250, step: 'validate' },
        },
        {
          key: 'reserve_inventory',
          type: 'inventory.reserve',
          queue: 'orders',
          dependsOn: ['validate_order'],
          payload: { delayMs: 400, step: 'inventory' },
        },
        {
          key: 'charge_card',
          type: 'payment.capture',
          queue: 'payments',
          dependsOn: ['validate_order'],
          payload: { delayMs: 450, step: 'payment' },
        },
        {
          key: 'generate_invoice',
          type: 'invoice.generate',
          queue: 'billing',
          dependsOn: ['reserve_inventory', 'charge_card'],
          payload: { delayMs: 300, step: 'invoice' },
        },
        {
          key: 'send_receipt',
          type: 'email.send',
          queue: 'emails',
          dependsOn: ['generate_invoice'],
          payload: { delayMs: 220, step: 'receipt' },
        },
        {
          key: 'notify_warehouse',
          type: 'warehouse.notify',
          queue: 'logistics',
          dependsOn: ['generate_invoice'],
          payload: { delayMs: 240, step: 'warehouse' },
        },
      ],
    });
  }

  async seedPlaygroundIfEmpty(): Promise<boolean> {
    const { rows } = await this.pool.query<{ cnt: number }>(
      'SELECT COUNT(*)::int AS cnt FROM jobs;',
    );
    if ((rows[0]?.cnt ?? 0) > 0) {
      return false;
    }

    await this.upsertQueuePolicy('rate-limited', 6, 1000);
    await this.createSampleOrderDag();
    await this.enqueueBulk(
      Array.from({ length: 12 }, (_, idx) => ({
        queue: idx % 3 === 0 ? 'payments' : idx % 3 === 1 ? 'emails' : 'default',
        type:
          idx % 3 === 0
            ? 'payment.capture'
            : idx % 3 === 1
              ? 'email.send'
              : 'image.resize',
        payload: { delayMs: 250 + (idx % 4) * 80, sampleSeed: idx + 1 },
      })),
    );
    return true;
  }

  async resetPlayground(): Promise<void> {
    await withTransaction(this.pool, async (client) => {
      await client.query('DELETE FROM jobs;');
      await client.query('DELETE FROM dags;');
    });
  }
}
