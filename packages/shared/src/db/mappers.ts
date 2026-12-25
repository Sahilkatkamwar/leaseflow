import type {
  DagEdgeRecord,
  DagRecord,
  DagStatus,
  JobEventRecord,
  JobEventType,
  JobRecord,
  JobState,
  QueuePolicy,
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
  dag_id?: string | null;
  dag_node_key?: string | null;
  pending_deps?: number;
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
    dagId: row.dag_id ?? null,
    dagNodeKey: row.dag_node_key ?? null,
    pendingDeps: Number(row.pending_deps ?? 0),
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

export interface RawDagRow {
  id: string;
  name: string;
  status: DagStatus;
  total_nodes: number;
  completed_nodes: number;
  created_at: Date | string;
  completed_at: Date | string | null;
}

export function mapDagRow(row: RawDagRow): DagRecord {
  return {
    id: row.id,
    name: row.name,
    status: row.status,
    totalNodes: Number(row.total_nodes),
    completedNodes: Number(row.completed_nodes),
    createdAt: toIso(row.created_at)!,
    completedAt: toIso(row.completed_at),
  };
}

export interface RawDagEdgeRow {
  parent_job_id: string;
  child_job_id: string;
}

export function mapDagEdgeRow(row: RawDagEdgeRow): DagEdgeRecord {
  return {
    parentJobId: row.parent_job_id,
    childJobId: row.child_job_id,
  };
}

export interface RawQueuePolicyRow {
  queue: string;
  max_per_window: number;
  window_ms: number;
  updated_at: Date | string;
}

export function mapQueuePolicyRow(row: RawQueuePolicyRow): QueuePolicy {
  return {
    queue: row.queue,
    maxPerWindow: Number(row.max_per_window),
    windowMs: Number(row.window_ms),
    updatedAt: toIso(row.updated_at)!,
  };
}
