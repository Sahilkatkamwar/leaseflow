import type {
  DashboardSnapshot,
  JobEventRecord,
  JobRecord,
  QueuePolicy,
} from './types';

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
  });
  if (!res.ok) {
    let msg = `Request failed (${res.status})`;
    try {
      const body = (await res.json()) as { message?: string };
      if (body.message) {
        msg = body.message;
      }
    } catch {
      // keep fallback message
    }
    throw new Error(msg);
  }
  if (res.status === 204) {
    return undefined as T;
  }
  return (await res.json()) as T;
}

export const api = {
  getSnapshot: () => requestJson<DashboardSnapshot>('/api/playground/snapshot'),
  fireBurst: (count = 200) =>
    requestJson<{ enqueued: number }>('/api/playground/burst', {
      method: 'POST',
      body: JSON.stringify({ count }),
    }),
  fireSampleDag: () =>
    requestJson('/api/playground/sample-dag', {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  fireRateLimitDemo: () =>
    requestJson('/api/playground/rate-limit-demo', {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  firePoisonPill: () =>
    requestJson('/api/playground/poison-pill', {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  killWorker: (workerId = 'worker-2') =>
    requestJson('/api/playground/kill-worker', {
      method: 'POST',
      body: JSON.stringify({ workerId }),
    }),
  reviveWorker: (workerId = 'worker-2') =>
    requestJson('/api/playground/revive-worker', {
      method: 'POST',
      body: JSON.stringify({ workerId }),
    }),
  resetPlayground: () =>
    requestJson('/api/playground/reset', {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  getJobDetail: (jobId: string) =>
    requestJson<{ job: JobRecord; events: JobEventRecord[] }>(
      `/api/jobs/${jobId}`,
    ),
  retryJob: (jobId: string) =>
    requestJson<{ job: JobRecord }>(`/api/jobs/${jobId}/retry`, {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  replayDlq: (jobId: string) =>
    requestJson<{ job: JobRecord }>(`/api/dlq/${jobId}/replay`, {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  upsertQueuePolicy: (queue: string, maxPerWindow: number, windowMs: number) =>
    requestJson<{ policy: QueuePolicy }>(
      `/api/queues/${encodeURIComponent(queue)}/policy`,
      {
        method: 'PUT',
        body: JSON.stringify({ maxPerWindow, windowMs }),
      },
    ),
  deleteQueuePolicy: (queue: string) =>
    requestJson<void>(`/api/queues/${encodeURIComponent(queue)}/policy`, {
      method: 'DELETE',
    }),
  submitCustomDag: (name: string, nodes: unknown[]) =>
    requestJson('/api/dags', {
      method: 'POST',
      body: JSON.stringify({ name, nodes }),
    }),
};
