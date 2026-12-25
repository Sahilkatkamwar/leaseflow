CREATE TABLE IF NOT EXISTS dags (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running'
    CHECK (status IN ('running', 'completed', 'failed')),
  total_nodes INTEGER NOT NULL CHECK (total_nodes >= 1),
  completed_nodes INTEGER NOT NULL DEFAULT 0 CHECK (completed_nodes >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);

DO $$
DECLARE
  c RECORD;
BEGIN
  FOR c IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'jobs'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%state%'
  LOOP
    EXECUTE format('ALTER TABLE jobs DROP CONSTRAINT %I', c.conname);
  END LOOP;
END $$;

ALTER TABLE jobs
  ADD CONSTRAINT jobs_state_check
  CHECK (state IN ('waiting', 'pending', 'active', 'stale', 'completed', 'failed', 'dlq'));

ALTER TABLE jobs
  ADD COLUMN IF NOT EXISTS dag_id UUID REFERENCES dags(id) ON DELETE CASCADE,
  ADD COLUMN IF NOT EXISTS dag_node_key TEXT,
  ADD COLUMN IF NOT EXISTS pending_deps INTEGER NOT NULL DEFAULT 0 CHECK (pending_deps >= 0);

CREATE TABLE IF NOT EXISTS job_dependencies (
  parent_job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  child_job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  PRIMARY KEY (parent_job_id, child_job_id),
  CHECK (parent_job_id <> child_job_id)
);

CREATE INDEX IF NOT EXISTS idx_job_dependencies_child
  ON job_dependencies (child_job_id);

CREATE INDEX IF NOT EXISTS idx_jobs_dag_id
  ON jobs (dag_id)
  WHERE dag_id IS NOT NULL;

DROP INDEX IF EXISTS idx_jobs_claimable_global;
CREATE INDEX idx_jobs_claimable_global
  ON jobs (priority DESC, available_at ASC, created_at ASC)
  WHERE state IN ('pending', 'stale') AND pending_deps = 0;

DROP INDEX IF EXISTS idx_jobs_claimable_queue;
CREATE INDEX idx_jobs_claimable_queue
  ON jobs (queue, priority DESC, available_at ASC, created_at ASC)
  WHERE state IN ('pending', 'stale') AND pending_deps = 0;

CREATE TABLE IF NOT EXISTS queue_policies (
  queue TEXT PRIMARY KEY,
  max_per_window INTEGER NOT NULL CHECK (max_per_window >= 1),
  window_ms INTEGER NOT NULL CHECK (window_ms >= 50),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
