export type JobState =
  | 'pending'
  | 'active'
  | 'stale'
  | 'completed'
  | 'failed'
  | 'dlq';

export type JobEventType =
  | 'enqueued'
  | 'deduplicated'
  | 'claimed'
  | 'heartbeat'
  | 'stale'
  | 'requeued'
  | 'completed'
  | 'dlq'
  | 'replayed'
  | 'cancelled';

export type WorkerStatus = 'running' | 'draining' | 'dead' | 'stopped';

export interface JobRecord {
  id: string;
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: number;
  attempts: number;
  maxAttempts: number;
  backoffBaseMs: number;
  idempotencyKey: string | null;
  lockedBy: string | null;
  leaseToken: string | null;
  leaseExpiresAt: string | null;
  availableAt: string;
  startedAt: string | null;
  completedAt: string | null;
  deadLetteredAt: string | null;
  staleRecoveries: number;
  lastError: string | null;
  result: Record<string, unknown> | null;
  createdAt: string;
  updatedAt: string;
}

export interface JobEventRecord {
  id: number;
  jobId: string;
  eventType: JobEventType;
  workerId: string | null;
  details: Record<string, unknown>;
  createdAt: string;
}

export interface WorkerRecord {
  workerId: string;
  status: WorkerStatus;
  hostname: string;
  concurrency: number;
  activeJobs: number;
  processedCount: number;
  failedCount: number;
  lastHeartbeatAt: string;
  startedAt: string;
  stoppedAt: string | null;
}

export interface EnqueueJobInput {
  queue?: string;
  type: string;
  payload?: Record<string, unknown>;
  priority?: number;
  maxAttempts?: number;
  backoffBaseMs?: number;
  idempotencyKey?: string;
  delayMs?: number;
}

export interface EnqueueJobResult {
  job: JobRecord;
  deduplicated: boolean;
}

export interface QueueStats {
  pending: number;
  active: number;
  stale: number;
  completed: number;
  failed: number;
  dlq: number;
  total: number;
}

export const REDIS_CHANNELS = {
  JOBS_READY: 'leaseflow:jobs:ready',
  EVENTS: 'leaseflow:events',
  WORKER_CONTROL: 'leaseflow:worker:control',
} as const;

export type StreamEvent =
  | {
      kind: 'job.transition';
      jobId: string;
      queue: string;
      type: string;
      fromState: JobState | null;
      toState: JobState;
      workerId?: string | null;
      attempts?: number;
      staleRecoveries?: number;
      durationMs?: number;
      error?: string | null;
      timestamp: string;
    }
  | {
      kind: 'worker.heartbeat' | 'worker.status';
      workerId: string;
      status: WorkerStatus;
      activeJobs: number;
      processedCount: number;
      failedCount: number;
      timestamp: string;
    };

export interface WorkerControlCommand {
  action: 'kill' | 'revive';
  workerId: string;
  issuedAt: string;
}
