# LeaseFlow

A distributed job queue and DAG workflow engine engineered with **TypeScript**, **Fastify**, **PostgreSQL**, **Redis**, **React**, **Docker Compose**, and **k6**.

LeaseFlow focuses on real systems-engineering guarantees rather than CRUD boilerplate: atomic multi-worker job claiming (`SELECT ... FOR UPDATE SKIP LOCKED`), UUID fencing tokens to prevent zombie double-execution, lease + heartbeat crash recovery, deterministic DAG execution, and a strict PostgreSQL-vs-Redis split that eliminates split-brain bugs.

---

## Architecture: Zero Split-Brain Storage Split

A common pitfall in dual-store job queues is duplicating job state in both PostgreSQL and Redis and drifting out of sync under failure. LeaseFlow draws a strict boundary:

| Concern | Owner | Why |
| :--- | :--- | :--- |
| **Job state machine** (`waiting`, `pending`, `active`, `stale`, `completed`, `failed`, `dlq`) | **PostgreSQL** | ACID transactions guarantee linearizable state transitions on disk. |
| **Atomic worker claiming** (`FOR UPDATE SKIP LOCKED`) | **PostgreSQL** | Multiple independent worker containers lock disjoint candidate rows without blocking. |
| **Lease ownership & fencing** (`locked_by`, `lease_token`, `lease_expires_at`) | **PostgreSQL** | Every claim mints a new UUID `lease_token`. Completions/heartbeats check `(id, state='active', locked_by, lease_token)` so a paused or partitioned worker cannot overwrite a reclaimed job. |
| **Idempotency keys** | **PostgreSQL** | Partial unique index `ON (idempotency_key) WHERE idempotency_key IS NOT NULL` makes concurrent duplicate submissions safe via `ON CONFLICT DO NOTHING`. |
| **DAG edges & fan-in counters** (`job_dependencies`, `pending_deps`) | **PostgreSQL** | Parent completion atomically decrements `pending_deps` and flips `waiting -> pending` in the same transaction. |
| **DLQ & audit trail** (`job_events`) | **PostgreSQL** | Immutable per-job lifecycle log (`enqueued -> claimed -> stale -> claimed -> completed`). |
| **Instant worker wakeups** (`leaseflow:jobs:ready`) | **Redis Pub/Sub** | Wakes idle workers immediately after commit without hammering Postgres with tight `SELECT` polling loops (backed by a slow safety poll + `pg_notify` trigger). |
| **Per-queue rate limiting** (`leaseflow:ratelimit:<queue>`) | **Redis Lua** | Atomic ZSET sliding-window script (`ZREMRANGEBYSCORE` + `ZCARD` + `ZADD`) shared across all worker containers. |
| **Live dashboard stream & chaos control** | **Redis Pub/Sub** | Streams transition frames to Fastify SSE (`/api/stream`) and broadcasts `kill`/`revive` signals for the Chaos Simulator. |

---

## Job State Machine & Crash Recovery Flow

```
  [DAG parent pending]
          │ (all parents complete, pending_deps == 0)
          ▼
     ┌─► pending ◄──────────────────────────┐
     │     │                                │
     │     │ FOR UPDATE SKIP LOCKED         │ (transient error:
     │     ▼ (mints fresh lease_token)      │  exponential backoff + jitter)
     │   active ────────────────────────────┘
     │     │
     │     ├──► (lease_expires_at < NOW() & attempts < max_attempts)
     │     │          │
     │     │          ▼
     │     │        stale ──► (reclaimed by healthy worker via SKIP LOCKED)
     │     │
     │     ├──► (attempts >= max_attempts) ──► dlq ──(POST /api/dlq/:id/replay)──┘
     │     │
     │     └──► completed
     │
  (manual retry / replay)
```

### What Happens When Worker #2 Gets `kill -9`'d?
1. While Worker #2 runs a task, the job row is `active` with `locked_by = 'worker-2'`, a unique `lease_token`, and `lease_expires_at = NOW() + leaseDurationMs`.
2. Worker #2 stops sending heartbeats immediately (simulated `SIGKILL` in Playground Mode or container kill).
3. Once `lease_expires_at < NOW()`, the distributed reaper on Workers #1/#3 locks the expired row with `FOR UPDATE SKIP LOCKED`, clears `locked_by`/`lease_token`, increments `stale_recoveries`, transitions it to `stale`, and publishes a Redis wakeup.
4. Worker #1 or #3 immediately reclaims the `stale` job with a **new** `lease_token` and completes it once. If Worker #2 ever came back from a GC pause with its old `lease_token`, its `UPDATE ... WHERE lease_token = $old` matches 0 rows and aborts safely.

---

## Zero-Login Chaos Playground (React + Fastify SSE)

Opening the web UI loads directly into **Playground Mode** (pre-seeded automatically if empty) with interactive failure-proof controls:
- **Fire 200 Jobs** — Bulk-enqueues 200 jobs and streams live throughput (`jobs/s`), p95 execution latency, and queue depth across 3 worker containers.
- **Kill Worker #2 / Revive Worker #2** — Triggers a real crash simulation on `worker-2` so you can watch its leased jobs time out, transition to `STALE`, and get reclaimed by `worker-1` and `worker-3` with zero duplicate completions.
- **Fire Sample DAG & Cycle Detection** — Visualizes a 6-node e-commerce diamond DAG (`validate_order -> [reserve_inventory, charge_card] -> generate_invoice -> [send_receipt, notify_warehouse]`) and verifies Kahn's topological cycle rejection (`400 VALIDATION_ERROR`).
- **Rate-Limit Burst (5/s)** — Enforces a global Redis Lua sliding-window policy across all worker containers.
- **Poison Pill &rarr; DLQ** — Demonstrates exponential backoff retries exhausting into DLQ with 1-click inspection and replay.

---

## Repository Structure

```
leaseflow/
├── packages/shared/       # State machine, Kahn's DAG toposort, backoff math, SQL migrations, Redis coordinator & Lua rate limiter
├── apps/api/              # Fastify REST + SSE control plane & Chaos Playground endpoints
├── apps/worker/           # Distributed worker daemon (SKIP LOCKED claimer, heartbeat, reaper, SIGTERM drain)
├── apps/web/              # React + Vite live telemetry & Chaos Playground dashboard
├── benchmarks/            # k6 ingestion + idempotency contention load test
├── tests/                 # Integration test suite (runs against real PostgreSQL via DATABASE_URL or embedded-postgres)
└── docker-compose.yml     # Postgres 16 + Redis 7 + API + 3 independent workers + Nginx/React web
```

---

## Quick Start

### 1. Run Full Distributed Stack with Docker Compose
```bash
docker compose up --build
```
- **Live Playground Dashboard:** `http://localhost:5173`
- **API & Health Check:** `http://localhost:3001/health`

### 2. Local Development & Automated Verification (No Docker Required for Tests)
The integration test suite automatically connects to `TEST_DATABASE_URL` / `DATABASE_URL` if set, or spins up an isolated real PostgreSQL instance locally via `embedded-postgres`:

```bash
npm install
npm run typecheck
npm run build
npm test
```

### 3. Run k6 Contention & Throughput Benchmarks
With the stack running (`docker compose up`):
```bash
k6 run benchmarks/burst-jobs.js
```
The k6 script exercises two concurrent scenarios:
- `concurrent_ingestion`: ramps up to 150 job submissions/sec while workers drain concurrently (`p95 < 150ms` HTTP enqueue latency threshold).
- `idempotency_contention`: 10 concurrent VUs hammering the exact same `idempotencyKey` to verify `ON CONFLICT DO NOTHING` deduplication under contention.
