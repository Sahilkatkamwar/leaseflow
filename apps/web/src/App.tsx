import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity,
  Cpu,
  Flame,
  Gauge,
  GitBranch,
  Layers,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  Skull,
  Trash2,
  Zap,
} from 'lucide-react';
import { api } from './api';
import { DagVisualizer } from './components/DagVisualizer';
import { JobInspectorDrawer } from './components/JobInspectorDrawer';
import {
  ThroughputChart,
  type TelemetryPoint,
} from './components/ThroughputChart';
import type {
  DashboardSnapshot,
  JobState,
  StreamTransitionEvent,
} from './types';

type ActiveTab = 'jobs' | 'dag' | 'dlq' | 'ratelimit';

export function App() {
  const [snapshot, setSnapshot] = useState<DashboardSnapshot | null>(null);
  const [sseConnected, setSseConnected] = useState(false);
  const [telemetry, setTelemetry] = useState<TelemetryPoint[]>([]);
  const [liveFeed, setLiveFeed] = useState<StreamTransitionEvent[]>([]);
  const [activeTab, setActiveTab] = useState<ActiveTab>('jobs');
  const [stateFilter, setStateFilter] = useState<JobState | 'all'>('all');
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [policyQueue, setPolicyQueue] = useState('rate-limited');
  const [policyMax, setPolicyMax] = useState(6);
  const [policyWindow, setPolicyWindow] = useState(1000);

  const applySnapshot = useCallback((next: DashboardSnapshot) => {
    setSnapshot(next);
    setTelemetry((prev) => {
      const point: TelemetryPoint = {
        ts: next.timestamp,
        jobsPerSecond: next.metrics.jobsPerSecond,
        active: next.stats.active,
        pending: next.stats.pending,
        stale: next.stats.stale,
      };
      return [...prev.slice(-44), point];
    });
  }, []);

  const refreshSnapshot = useCallback(async () => {
    try {
      const data = await api.getSnapshot();
      applySnapshot(data);
    } catch {
      // handled gracefully by SSE reconnect
    }
  }, [applySnapshot]);

  useEffect(() => {
    void refreshSnapshot();

    const source = new EventSource('/api/stream');
    source.onopen = () => setSseConnected(true);
    source.onerror = () => setSseConnected(false);

    source.addEventListener('snapshot', (ev) => {
      setSseConnected(true);
      const parsed = JSON.parse((ev as MessageEvent).data) as DashboardSnapshot;
      applySnapshot(parsed);
    });

    source.addEventListener('transition', (ev) => {
      const parsed = JSON.parse(
        (ev as MessageEvent).data,
      ) as StreamTransitionEvent;
      if (parsed.kind === 'job.transition') {
        setLiveFeed((prev) => [parsed, ...prev.slice(0, 29)]);
      }
    });

    return () => {
      source.close();
    };
  }, [applySnapshot, refreshSnapshot]);

  const worker2 = useMemo(
    () => snapshot?.workers.find((w) => w.workerId === 'worker-2'),
    [snapshot],
  );
  const worker2Dead = worker2?.status === 'dead' || worker2?.status === 'stopped';

  const runAction = async (label: string, fn: () => Promise<unknown>) => {
    setBusyAction(label);
    setNotice(null);
    try {
      await fn();
      await refreshSnapshot();
    } catch (err) {
      setNotice(err instanceof Error ? err.message : 'Action failed');
    } finally {
      setBusyAction(null);
    }
  };

  const filteredJobs = useMemo(() => {
    const jobs = snapshot?.recentJobs ?? [];
    if (stateFilter === 'all') {
      return jobs;
    }
    return jobs.filter((j) => j.state === stateFilter);
  }, [snapshot, stateFilter]);

  const dlqJobs = useMemo(
    () => (snapshot?.recentJobs ?? []).filter((j) => j.state === 'dlq'),
    [snapshot],
  );

  const stats = snapshot?.stats ?? {
    waiting: 0,
    pending: 0,
    active: 0,
    stale: 0,
    completed: 0,
    failed: 0,
    dlq: 0,
    total: 0,
  };

  const metrics = snapshot?.metrics ?? {
    completedLast10s: 0,
    completedLast60s: 0,
    jobsPerSecond: 0,
    avgDurationMs: 0,
    p95DurationMs: 0,
    staleRecoveriesTotal: 0,
  };

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand-wrap">
          <div className="brand-mark">
            <Layers size={20} />
          </div>
          <div>
            <div className="brand-title-row">
              <h1>LeaseFlow</h1>
              <span className="pill pill-playground">Zero-Login Playground</span>
            </div>
            <p className="muted">
              PostgreSQL <code>SKIP LOCKED</code> Source of Truth + Redis Pub/Sub
              &amp; Lua Sliding-Window Coordination
            </p>
          </div>
        </div>

        <div className="topbar-status">
          <span className={`sse-pill ${sseConnected ? 'sse-live' : 'sse-down'}`}>
            <span className="pulse-dot" />
            {sseConnected ? 'SSE STREAM LIVE' : 'RECONNECTING'}
          </span>
        </div>
      </header>

      <section className="chaos-bar panel">
        <div className="chaos-info">
          <h2>Chaos &amp; Load Simulator</h2>
          <p className="muted">
            Fire concurrent bursts, simulate <code>kill -9</code> on Worker #2 to
            watch leased jobs turn <code>STALE</code> and recover without
            duplicates, or test DAG dependencies &amp; DLQ replay.
          </p>
        </div>

        <div className="chaos-buttons">
          <button
            className="btn btn-primary"
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('burst', async () => {
                await api.fireBurst(200);
                setNotice('Enqueued 200 concurrent jobs across queues.');
              })
            }
            type="button"
          >
            <Flame size={16} /> Fire 200 Jobs
          </button>

          <button
            className={`btn ${worker2Dead ? 'btn-emerald' : 'btn-danger'}`}
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('worker2', async () => {
                if (worker2Dead) {
                  await api.reviveWorker('worker-2');
                  setNotice('Sent REVIVE signal to worker-2 over Redis Pub/Sub.');
                } else {
                  await api.killWorker('worker-2');
                  setNotice(
                    'Simulated SIGKILL on worker-2 — watch its active leases expire, flip STALE, and get reclaimed by worker-1 & worker-3.',
                  );
                }
              })
            }
            type="button"
          >
            {worker2Dead ? <RefreshCw size={16} /> : <Skull size={16} />}
            {worker2Dead ? 'Revive Worker #2' : 'Kill Worker #2'}
          </button>

          <button
            className="btn btn-secondary"
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('dag', async () => {
                await api.fireSampleDag();
                setActiveTab('dag');
                setNotice('Launched 6-node Order Fulfillment DAG.');
              })
            }
            type="button"
          >
            <GitBranch size={16} /> Fire Sample DAG
          </button>

          <button
            className="btn btn-secondary"
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('ratelimit', async () => {
                await api.fireRateLimitDemo();
                setNotice(
                  'Enqueued 24 jobs to rate-limited queue (Redis Lua limit: 5 jobs / 1000ms).',
                );
              })
            }
            type="button"
          >
            <Gauge size={16} /> Rate-Limit Burst (5/s)
          </button>

          <button
            className="btn btn-secondary"
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('poison', async () => {
                await api.firePoisonPill();
                setNotice(
                  'Submitted poison-pill job (3 retries with exponential backoff -> DLQ).',
                );
              })
            }
            type="button"
          >
            <ShieldAlert size={16} /> Poison Pill &rarr; DLQ
          </button>

          <button
            className="btn btn-ghost"
            disabled={busyAction !== null}
            onClick={() =>
              void runAction('reset', async () => {
                await api.resetPlayground();
                setLiveFeed([]);
                setNotice('Playground jobs cleared.');
              })
            }
            type="button"
          >
            <Trash2 size={16} /> Reset
          </button>
        </div>

        {notice && <div className="notice-bar">{notice}</div>}
      </section>

      <section className="kpi-grid">
        <div className="kpi-card">
          <span className="kpi-label">Pending</span>
          <strong className="kpi-value text-sky">{stats.pending}</strong>
          <span className="kpi-sub">Waiting (DAG): {stats.waiting}</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Active Leased</span>
          <strong className="kpi-value text-indigo">{stats.active}</strong>
          <span className="kpi-sub">Locked via SKIP LOCKED</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Stale Recoveries</span>
          <strong className="kpi-value text-amber">
            {stats.stale} / {metrics.staleRecoveriesTotal}
          </strong>
          <span className="kpi-sub">Now stale / Total recovered</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Completed</span>
          <strong className="kpi-value text-emerald">{stats.completed}</strong>
          <span className="kpi-sub">{metrics.completedLast60s} in last 60s</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Dead-Letter Queue</span>
          <strong className="kpi-value text-rose">{stats.dlq}</strong>
          <span className="kpi-sub">Failed: {stats.failed}</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">p95 Exec Latency</span>
          <strong className="kpi-value">{metrics.p95DurationMs} ms</strong>
          <span className="kpi-sub">Avg: {metrics.avgDurationMs} ms</span>
        </div>
      </section>

      <section className="telemetry-grid">
        <ThroughputChart points={telemetry} />

        <div className="panel workers-panel">
          <div className="panel-header">
            <div>
              <h3>
                <Cpu size={16} className="inline-icon" /> Distributed Workers (
                {snapshot?.workers.length ?? 0})
              </h3>
              <p className="muted">Independent containers competing safely</p>
            </div>
          </div>

          <div className="worker-list">
            {(snapshot?.workers ?? []).length === 0 ? (
              <div className="empty-state">
                No active worker heartbeats detected yet. Start{' '}
                <code>docker compose up</code> or run worker processes.
              </div>
            ) : (
              snapshot?.workers.map((worker) => {
                const isDead =
                  worker.status === 'dead' || worker.status === 'stopped';
                return (
                  <div
                    key={worker.workerId}
                    className={`worker-card ${isDead ? 'worker-card-dead' : ''}`}
                  >
                    <div className="worker-top">
                      <div>
                        <strong>{worker.workerId}</strong>
                        <span className="muted worker-host">
                          {worker.hostname}
                        </span>
                      </div>
                      <span className={`badge badge-worker-${worker.status}`}>
                        {worker.status.toUpperCase()}
                      </span>
                    </div>

                    <div className="worker-metrics">
                      <span>
                        Slots: {worker.activeJobs}/{worker.concurrency}
                      </span>
                      <span>Done: {worker.processedCount}</span>
                      <span>Err: {worker.failedCount}</span>
                    </div>

                    <div className="worker-actions">
                      <span className="muted">
                        HB:{' '}
                        {new Date(worker.lastHeartbeatAt).toLocaleTimeString()}
                      </span>
                      <button
                        type="button"
                        className={`btn btn-xs ${
                          isDead ? 'btn-emerald' : 'btn-danger'
                        }`}
                        onClick={() =>
                          void runAction(`w-${worker.workerId}`, async () => {
                            if (isDead) {
                              await api.reviveWorker(worker.workerId);
                            } else {
                              await api.killWorker(worker.workerId);
                            }
                          })
                        }
                      >
                        {isDead ? 'Revive' : 'Kill'}
                      </button>
                    </div>
                  </div>
                );
              })
            )}
          </div>
        </div>
      </section>

      <div className="tabs-bar">
        <button
          type="button"
          className={`tab-btn ${activeTab === 'jobs' ? 'tab-active' : ''}`}
          onClick={() => setActiveTab('jobs')}
        >
          <Activity size={15} /> Live Jobs &amp; Stream ({stats.total})
        </button>
        <button
          type="button"
          className={`tab-btn ${activeTab === 'dag' ? 'tab-active' : ''}`}
          onClick={() => setActiveTab('dag')}
        >
          <GitBranch size={15} /> DAG Workflows ({snapshot?.dags.length ?? 0})
        </button>
        <button
          type="button"
          className={`tab-btn ${activeTab === 'dlq' ? 'tab-active' : ''}`}
          onClick={() => setActiveTab('dlq')}
        >
          <ShieldAlert size={15} /> Dead-Letter Queue ({stats.dlq})
        </button>
        <button
          type="button"
          className={`tab-btn ${activeTab === 'ratelimit' ? 'tab-active' : ''}`}
          onClick={() => setActiveTab('ratelimit')}
        >
          <Zap size={15} /> Rate Limiter &amp; Split Architecture
        </button>
      </div>

      {activeTab === 'jobs' && (
        <section className="jobs-split">
          <div className="panel">
            <div className="panel-header">
              <h3>Job Queue Table (Click any row to inspect events)</h3>
              <div className="filter-pills">
                {(
                  [
                    'all',
                    'pending',
                    'waiting',
                    'active',
                    'stale',
                    'completed',
                    'dlq',
                  ] as const
                ).map((st) => (
                  <button
                    key={st}
                    type="button"
                    className={`filter-pill ${
                      stateFilter === st ? 'filter-active' : ''
                    }`}
                    onClick={() => setStateFilter(st)}
                  >
                    {st}
                  </button>
                ))}
              </div>
            </div>

            <div className="table-wrap">
              <table className="jobs-table">
                <thead>
                  <tr>
                    <th>State</th>
                    <th>Queue / Type</th>
                    <th>Worker</th>
                    <th>Attempts</th>
                    <th>Stale Rec.</th>
                    <th>Updated</th>
                  </tr>
                </thead>
                <tbody>
                  {filteredJobs.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="empty-cell">
                        No jobs match filter &ldquo;{stateFilter}&rdquo;.
                      </td>
                    </tr>
                  ) : (
                    filteredJobs.map((job) => (
                      <tr
                        key={job.id}
                        className="clickable-row"
                        onClick={() => setSelectedJobId(job.id)}
                      >
                        <td>
                          <span className={`badge badge-${job.state}`}>
                            {job.state}
                          </span>
                        </td>
                        <td>
                          <div className="cell-main">{job.type}</div>
                          <div className="muted cell-sub">
                            {job.queue}
                            {job.dagNodeKey ? ` • dag:${job.dagNodeKey}` : ''}
                          </div>
                        </td>
                        <td>
                          <code>{job.lockedBy ?? '—'}</code>
                        </td>
                        <td>
                          {job.attempts}/{job.maxAttempts}
                        </td>
                        <td>
                          {job.staleRecoveries > 0 ? (
                            <span className="badge badge-stale">
                              {job.staleRecoveries}x
                            </span>
                          ) : (
                            '0'
                          )}
                        </td>
                        <td className="muted">
                          {new Date(job.updatedAt).toLocaleTimeString()}
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <div className="panel stream-panel">
            <div className="panel-header">
              <div>
                <h3>Live Redis Event Ticker</h3>
                <p className="muted">Real-time state transitions</p>
              </div>
            </div>
            <div className="feed-list">
              {liveFeed.length === 0 ? (
                <div className="empty-state">
                  Trigger a burst or kill a worker to watch transitions stream in
                  real time.
                </div>
              ) : (
                liveFeed.map((ev, idx) => (
                  <div key={`${ev.jobId}-${ev.timestamp}-${idx}`} className="feed-item">
                    <div className="feed-top">
                      <span className={`badge badge-${ev.toState ?? 'pending'}`}>
                        {ev.fromState ? `${ev.fromState} → ${ev.toState}` : ev.toState}
                      </span>
                      <span className="muted">
                        {new Date(ev.timestamp).toLocaleTimeString()}
                      </span>
                    </div>
                    <div className="feed-meta">
                      <strong>{ev.type}</strong>
                      {ev.workerId ? ` • ${ev.workerId}` : ''}
                      {typeof ev.durationMs === 'number'
                        ? ` • ${ev.durationMs}ms`
                        : ''}
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>
        </section>
      )}

      {activeTab === 'dag' && (
        <DagVisualizer
          dags={snapshot?.dags ?? []}
          onRefresh={() => void refreshSnapshot()}
          onSelectJob={(id) => setSelectedJobId(id)}
        />
      )}

      {activeTab === 'dlq' && (
        <section className="panel">
          <div className="panel-header">
            <div>
              <h3>Dead-Letter Queue (DLQ)</h3>
              <p className="muted">
                Jobs that exhausted all retries or max-attempt lease expirations.
                Inspect errors and replay safely.
              </p>
            </div>
            <button
              className="btn btn-secondary btn-sm"
              type="button"
              onClick={() => void api.firePoisonPill().then(refreshSnapshot)}
            >
              <Play size={14} /> Spawn Poison Pill
            </button>
          </div>

          {dlqJobs.length === 0 ? (
            <div className="empty-state">
              Dead-Letter Queue is clean. Click <strong>Spawn Poison Pill</strong>{' '}
              to test exponential backoff exhaustion &rarr; DLQ &rarr; replay.
            </div>
          ) : (
            <div className="table-wrap">
              <table className="jobs-table">
                <thead>
                  <tr>
                    <th>Job</th>
                    <th>Attempts</th>
                    <th>Error</th>
                    <th>Dead-Lettered</th>
                    <th>Action</th>
                  </tr>
                </thead>
                <tbody>
                  {dlqJobs.map((job) => (
                    <tr key={job.id}>
                      <td>
                        <div className="cell-main">{job.type}</div>
                        <code className="muted">{job.id.slice(0, 8)}</code>
                      </td>
                      <td>
                        {job.attempts}/{job.maxAttempts}
                      </td>
                      <td className="text-rose">{job.lastError ?? 'Failed'}</td>
                      <td className="muted">
                        {job.deadLetteredAt
                          ? new Date(job.deadLetteredAt).toLocaleTimeString()
                          : '—'}
                      </td>
                      <td>
                        <div className="row-actions">
                          <button
                            className="btn btn-secondary btn-xs"
                            type="button"
                            onClick={() => setSelectedJobId(job.id)}
                          >
                            Inspect
                          </button>
                          <button
                            className="btn btn-primary btn-xs"
                            type="button"
                            onClick={() =>
                              void runAction(`replay-${job.id}`, () =>
                                api.replayDlq(job.id),
                              )
                            }
                          >
                            <RotateCcw size={12} /> Replay
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      {activeTab === 'ratelimit' && (
        <section className="arch-grid">
          <div className="panel">
            <div className="panel-header">
              <div>
                <h3>Redis Lua Sliding-Window Policies</h3>
                <p className="muted">
                  Enforced globally across all worker containers before execution
                </p>
              </div>
            </div>

            <form
              className="policy-form"
              onSubmit={(e) => {
                e.preventDefault();
                void runAction('policy', () =>
                  api.upsertQueuePolicy(policyQueue, policyMax, policyWindow),
                );
              }}
            >
              <label>
                Queue
                <input
                  value={policyQueue}
                  onChange={(e) => setPolicyQueue(e.target.value)}
                  required
                />
              </label>
              <label>
                Max Jobs
                <input
                  type="number"
                  min={1}
                  value={policyMax}
                  onChange={(e) => setPolicyMax(Number(e.target.value))}
                  required
                />
              </label>
              <label>
                Window (ms)
                <input
                  type="number"
                  min={50}
                  value={policyWindow}
                  onChange={(e) => setPolicyWindow(Number(e.target.value))}
                  required
                />
              </label>
              <button className="btn btn-primary btn-sm" type="submit">
                Save Policy
              </button>
            </form>

            <div className="policy-list">
              {(snapshot?.policies ?? []).map((p) => (
                <div key={p.queue} className="policy-row">
                  <div>
                    <strong>{p.queue}</strong>
                    <span className="muted">
                      {' '}
                      — max {p.maxPerWindow} jobs / {p.windowMs}ms
                    </span>
                  </div>
                  <button
                    className="btn btn-ghost btn-xs"
                    type="button"
                    onClick={() =>
                      void runAction(`del-${p.queue}`, () =>
                        api.deleteQueuePolicy(p.queue),
                      )
                    }
                  >
                    Remove
                  </button>
                </div>
              ))}
            </div>
          </div>

          <div className="panel">
            <div className="panel-header">
              <div>
                <h3>Zero Split-Brain Storage Split</h3>
                <p className="muted">Exact boundary between PostgreSQL &amp; Redis</p>
              </div>
            </div>
            <div className="split-cards">
              <div className="split-box">
                <h4>PostgreSQL (Source of Truth)</h4>
                <ul>
                  <li>ACID job states &amp; <code>SKIP LOCKED</code> atomic claims</li>
                  <li>UUID <code>lease_token</code> fencing &amp; lease expiry</li>
                  <li>Partial unique index for <code>idempotency_key</code></li>
                  <li>DAG <code>job_dependencies</code> &amp; atomic <code>pending_deps</code></li>
                  <li>Append-only <code>job_events</code> &amp; Dead-Letter Queue</li>
                </ul>
              </div>
              <div className="split-box">
                <h4>Redis (Speed &amp; Coordination)</h4>
                <ul>
                  <li>Pub/Sub worker wakeups (<code>leaseflow:jobs:ready</code>)</li>
                  <li>Atomic Lua ZSET sliding-window rate limiter</li>
                  <li>SSE transition fan-out (<code>leaseflow:events</code>)</li>
                  <li>Chaos control channel (<code>leaseflow:worker:control</code>)</li>
                  <li>Zero authoritative job state stored in memory</li>
                </ul>
              </div>
            </div>
          </div>
        </section>
      )}

      <JobInspectorDrawer
        jobId={selectedJobId}
        onClose={() => setSelectedJobId(null)}
        onRefresh={() => void refreshSnapshot()}
      />
    </div>
  );
}

export default App;
