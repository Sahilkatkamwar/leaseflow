# LeaseFlow

A distributed job queue and lease-recovery engine built with **TypeScript**, **Fastify**, **PostgreSQL**, **Redis**, and **Docker Compose**.

## Phase 1 Architecture (Core Engine)

- **PostgreSQL as Source of Truth:** All job states (`pending`, `active`, `stale`, `completed`, `failed`, `dlq`), leases (`locked_by`, `lease_token`, `lease_expires_at`), retry schedules, idempotency keys, audit events, and Dead-Letter Queue (DLQ) records live inside ACID PostgreSQL transactions.
- **Redis as Speed & Coordination Layer:** Ephemeral Pub/Sub notifications (`leaseflow:jobs:ready`, `leaseflow:events`) wake idle workers immediately without polling pressure or split-brain state.
- **Atomic Worker Claiming:** Competing workers claim work via `SELECT ... FOR UPDATE SKIP LOCKED` with per-lease UUID fencing tokens (`lease_token`), preventing double execution and stale-worker completions.
- **Crash & Zombie Recovery:** Workers extend active leases on a heartbeat interval; an independent reaper sweeps expired leases into `stale` so healthy workers safely reclaim interrupted work.
- **Reliability Primitives:** Partial unique index on `idempotency_key`, exponential backoff with bounded jitter, DLQ promotion + replay API, and graceful `SIGTERM` draining.

## Running Locally

```bash
docker compose up --build
```

## Verification

```bash
npm install
npm run typecheck
npm run build
npm test
```
