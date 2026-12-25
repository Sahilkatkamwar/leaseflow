import type {
  JobEventRecord,
  JobEventType,
  JobRecord,
  JobState,
  WorkerRecord,
  WorkerStatus,
} from '../types.js';

function toIso(value: Date | string | null | undefined): string | null {
  if (!value) {
    return null;
  }
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

export interface RawJobRow {
  id: string;
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: number;
  attempts: number;
  max_attempts: number;
  backoff_base_ms: number;
  idempotency_key: string | null;
  locked_by: string | null;
  lease_token: string | null;
  lease_expires_at: Date | string | null;
  available_at: Date | string;
  started_at: Date | string | null;
  completed_at: Date | string | null;
  dead_lettered_at: Date | string | null;
  stale_recoveries: number;
  last_error: string | null;
  result: Record<string, unknown> | null;
  created_at: Date | string;
  updated_at: Date | string;
}

export function mapJobRow(row: RawJobRow): JobRecord {
  return {
    id: row.id,
    queue: row.queue,
    type: row.type,
    payload: row.payload ?? {},
    state: row.state,
    priority: Number(row.priority),
    attempts: Number(row.attempts),
    maxAttempts: Number(row.max_attempts),
    backoffBaseMs: Number(row.backoff_base_ms),
    idempotencyKey: row.idempotency_key,
    lockedBy: row.locked_by,
    leaseToken: row.lease_token,
    leaseExpiresAt: toIso(row.lease_expires_at),
    availableAt: toIso(row.available_at)!,
    startedAt: toIso(row.started_at),
    completedAt: toIso(row.completed_at),
    deadLetteredAt: toIso(row.dead_lettered_at),
    staleRecoveries: Number(row.stale_recoveries ?? 0),
    lastError: row.last_error,
    result: row.result ?? null,
    createdAt: toIso(row.created_at)!,
    updatedAt: toIso(row.updated_at)!,
  };
}

export interface RawJobEventRow {
  id: string | number;
  job_id: string;
  event_type: JobEventType;
  worker_id: string | null;
  details: Record<string, unknown>;
  created_at: Date | string;
}

export function mapJobEventRow(row: RawJobEventRow): JobEventRecord {
  return {
    id: Number(row.id),
    jobId: row.job_id,
    eventType: row.event_type,
    workerId: row.worker_id,
    details: row.details ?? {},
    createdAt: toIso(row.created_at)!,
  };
}

export interface RawWorkerRow {
  worker_id: string;
  status: WorkerStatus;
  hostname: string;
  concurrency: number;
  active_jobs: number;
  processed_count: string | number;
  failed_count: string | number;
  last_heartbeat_at: Date | string;
  started_at: Date | string;
  stopped_at: Date | string | null;
}

export function mapWorkerRow(row: RawWorkerRow): WorkerRecord {
  return {
    workerId: row.worker_id,
    status: row.status,
    hostname: row.hostname,
    concurrency: Number(row.concurrency),
    activeJobs: Number(row.active_jobs),
    processedCount: Number(row.processed_count),
    failedCount: Number(row.failed_count),
    lastHeartbeatAt: toIso(row.last_heartbeat_at)!,
    startedAt: toIso(row.started_at)!,
    stoppedAt: toIso(row.stopped_at),
  };
}
