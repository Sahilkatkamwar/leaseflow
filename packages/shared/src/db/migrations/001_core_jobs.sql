CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  queue TEXT NOT NULL DEFAULT 'default',
  type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  state TEXT NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending', 'active', 'stale', 'completed', 'failed', 'dlq')),
  priority INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
  backoff_base_ms INTEGER NOT NULL DEFAULT 500 CHECK (backoff_base_ms >= 0),
  idempotency_key TEXT,
  locked_by TEXT,
  lease_token UUID,
  lease_expires_at TIMESTAMPTZ,
  available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  dead_lettered_at TIMESTAMPTZ,
  stale_recoveries INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  result JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_claimable_global
  ON jobs (priority DESC, available_at ASC, created_at ASC)
  WHERE state IN ('pending', 'stale');

CREATE INDEX IF NOT EXISTS idx_jobs_claimable_queue
  ON jobs (queue, priority DESC, available_at ASC, created_at ASC)
  WHERE state IN ('pending', 'stale');

CREATE INDEX IF NOT EXISTS idx_jobs_lease_expiry
  ON jobs (lease_expires_at ASC)
  WHERE state = 'active';

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_key
  ON jobs (idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_state_created
  ON jobs (state, created_at DESC);

CREATE TABLE IF NOT EXISTS job_events (
  id BIGSERIAL PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,
  worker_id TEXT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_job_events_job_id
  ON job_events (job_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_job_events_created
  ON job_events (created_at DESC);

CREATE TABLE IF NOT EXISTS workers (
  worker_id TEXT PRIMARY KEY,
  status TEXT NOT NULL DEFAULT 'running'
    CHECK (status IN ('running', 'draining', 'dead', 'stopped')),
  hostname TEXT NOT NULL,
  concurrency INTEGER NOT NULL DEFAULT 1,
  active_jobs INTEGER NOT NULL DEFAULT 0,
  processed_count BIGINT NOT NULL DEFAULT 0,
  failed_count BIGINT NOT NULL DEFAULT 0,
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  stopped_at TIMESTAMPTZ
);

CREATE OR REPLACE FUNCTION notify_job_ready() RETURNS TRIGGER AS $$
BEGIN
  IF NEW.state IN ('pending', 'stale') THEN
    PERFORM pg_notify('leaseflow_jobs_ready', NEW.queue);
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_jobs_notify_ready ON jobs;
CREATE TRIGGER trg_jobs_notify_ready
  AFTER INSERT OR UPDATE OF state ON jobs
  FOR EACH ROW
  EXECUTE FUNCTION notify_job_ready();
