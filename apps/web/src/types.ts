export type JobState =
  | 'waiting'
  | 'pending'
  | 'active'
  | 'stale'
  | 'completed'
  | 'failed'
  | 'dlq';

export type WorkerStatus = 'running' | 'draining' | 'dead' | 'stopped';
export type DagStatus = 'running' | 'completed' | 'failed';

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
  dagId: string | null;
  dagNodeKey: string | null;
  pendingDeps: number;
  createdAt: string;
  updatedAt: string;
}

export interface JobEventRecord {
  id: number;
  jobId: string;
  eventType: string;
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

export interface DagRecord {
  id: string;
  name: string;
  status: DagStatus;
  totalNodes: number;
  completedNodes: number;
  createdAt: string;
  completedAt: string | null;
}

export interface DagEdgeRecord {
  parentJobId: string;
  childJobId: string;
}

export interface DagBundle {
  dag: DagRecord;
  nodes: JobRecord[];
  edges: DagEdgeRecord[];
}

export interface QueuePolicy {
  queue: string;
  maxPerWindow: number;
  windowMs: number;
  updatedAt: string;
}

export interface QueueStats {
  waiting: number;
  pending: number;
  active: number;
  stale: number;
  completed: number;
  failed: number;
  dlq: number;
  total: number;
}

export interface ThroughputMetrics {
  completedLast10s: number;
  completedLast60s: number;
  jobsPerSecond: number;
  avgDurationMs: number;
  p95DurationMs: number;
  staleRecoveriesTotal: number;
}

export interface DashboardSnapshot {
  stats: QueueStats;
  metrics: ThroughputMetrics;
  workers: WorkerRecord[];
  recentJobs: JobRecord[];
  dags: DagBundle[];
  policies: QueuePolicy[];
  timestamp: string;
}

export interface StreamTransitionEvent {
  kind: string;
  jobId?: string;
  queue?: string;
  type?: string;
  fromState?: JobState | null;
  toState?: JobState;
  workerId?: string | null;
  status?: WorkerStatus | DagStatus;
  attempts?: number;
  staleRecoveries?: number;
  durationMs?: number;
  error?: string | null;
  name?: string;
  timestamp: string;
}
