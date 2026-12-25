import React, { useEffect, useState } from 'react';
import { X, RotateCcw } from 'lucide-react';
import type { JobEventRecord, JobRecord } from '../types';
import { api } from '../api';

interface JobInspectorDrawerProps {
  jobId: string | null;
  onClose: () => void;
  onRefresh: () => void;
}

export const JobInspectorDrawer: React.FC<JobInspectorDrawerProps> = ({
  jobId,
  onClose,
  onRefresh,
}) => {
  const [data, setData] = useState<{
    job: JobRecord;
    events: JobEventRecord[];
  } | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    if (!jobId) {
      setData(null);
      return;
    }
    let cancelled = false;
    setLoading(true);
    api
      .getJobDetail(jobId)
      .then((res) => {
        if (!cancelled) {
          setData(res);
        }
      })
      .finally(() => {
        if (!cancelled) {
          setLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [jobId]);

  if (!jobId) {
    return null;
  }

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <aside className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-header">
          <div>
            <h3>Job Lifecycle Inspector</h3>
            <code className="muted">{jobId}</code>
          </div>
          <button className="icon-btn" onClick={onClose} type="button">
            <X size={18} />
          </button>
        </div>

        {loading && !data ? (
          <p className="muted">Loading PostgreSQL audit trail...</p>
        ) : data ? (
          <div className="drawer-body">
            <div className="kv-grid">
              <div>
                <span className="kv-label">State</span>
                <span className={`badge badge-${data.job.state}`}>
                  {data.job.state}
                </span>
              </div>
              <div>
                <span className="kv-label">Queue / Type</span>
                <strong>
                  {data.job.queue} / {data.job.type}
                </strong>
              </div>
              <div>
                <span className="kv-label">Attempts</span>
                <strong>
                  {data.job.attempts} / {data.job.maxAttempts}
                </strong>
              </div>
              <div>
                <span className="kv-label">Stale Recoveries</span>
                <strong>{data.job.staleRecoveries}</strong>
              </div>
              <div>
                <span className="kv-label">Locked By</span>
                <code>{data.job.lockedBy ?? '—'}</code>
              </div>
              <div>
                <span className="kv-label">Fencing Token</span>
                <code>{data.job.leaseToken?.slice(0, 8) ?? '—'}</code>
              </div>
            </div>

            {(data.job.state === 'dlq' || data.job.state === 'failed') && (
              <button
                className="btn btn-primary btn-sm"
                type="button"
                onClick={async () => {
                  if (data.job.state === 'dlq') {
                    await api.replayDlq(data.job.id);
                  } else {
                    await api.retryJob(data.job.id);
                  }
                  const updated = await api.getJobDetail(data.job.id);
                  setData(updated);
                  onRefresh();
                }}
              >
                <RotateCcw size={14} /> Replay / Retry Job
              </button>
            )}

            {data.job.lastError && (
              <div className="alert-banner alert-danger">
                <strong>Last Error:</strong> {data.job.lastError}
              </div>
            )}

            <div>
              <h4>PostgreSQL Audit Events ({data.events.length})</h4>
              <ul className="timeline">
                {data.events.map((ev) => (
                  <li key={ev.id} className="timeline-item">
                    <div className="timeline-top">
                      <span className={`badge badge-event-${ev.eventType}`}>
                        {ev.eventType}
                      </span>
                      <span className="muted">
                        {ev.workerId ? `${ev.workerId} • ` : ''}
                        {new Date(ev.createdAt).toLocaleTimeString()}
                      </span>
                    </div>
                    <pre className="code-block">
                      {JSON.stringify(ev.details, null, 2)}
                    </pre>
                  </li>
                ))}
              </ul>
            </div>

            <div>
              <h4>Payload</h4>
              <pre className="code-block">
                {JSON.stringify(data.job.payload, null, 2)}
              </pre>
            </div>

            {data.job.result && (
              <div>
                <h4>Result</h4>
                <pre className="code-block">
                  {JSON.stringify(data.job.result, null, 2)}
                </pre>
              </div>
            )}
          </div>
        ) : null}
      </aside>
    </div>
  );
};
