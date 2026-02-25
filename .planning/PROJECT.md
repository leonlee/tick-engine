# Tick Engine

## What This Is

A distributed scheduling system built in Go that supports cron, one-time, and interval schedules with multi-tenant isolation, partition-based leasing, at-least-once job execution with configurable retries, and dead-letter handling. Runs as a standalone service with PostgreSQL as the durable store.

## Core Value

Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing — correctness over latency.

## Requirements

### Validated

- ✓ Multi-tenant scheduling with full tenant isolation, quotas, and resource policies — v1.0
- ✓ One-time, cron, and interval schedule types with timezone support — v1.0
- ✓ Horizontal scale-out via partition-based leasing with heartbeats and fencing tokens — v1.0
- ✓ Per-task configurable failure policies (retry with backoff, fail fast, dead-letter) — v1.0
- ✓ Idempotent occurrence materialization and job execution via dedupe keys — v1.0
- ✓ Misfire policies: skip, fire_now, catch_up, next_only, clamp — with grace window — v1.0
- ✓ Audit log for schedule changes and manual interventions — v1.0
- ✓ Optimistic version checks on schedule updates, compare-and-swap on job state transitions — v1.0
- ✓ PostgreSQL as durable store — v1.0
- ✓ DAG cycle detection at schedule definition time — v1.0
- ✓ Dead-letter queue with inspection and replay — v1.0

### Active

- [ ] Two-tier time wheel: per-partition memory wheel (1-second tick) + DB minute-buckets (source of truth)
- [ ] Tunable promotion window per node for memory wheel lookahead
- [ ] DB reload + reconcile on partition rebalance (rebuild wheel from DB, reconcile in-flight jobs)
- [ ] WebSocket persistent connections between scheduler service and embedded executors
- [ ] Push-hint / pull-claim dispatch pattern (hints are best-effort, DB lease is authoritative)
- [ ] DAG-style job dependencies with runtime resolution (all/any/threshold)
- [ ] Backpressure handling with tenant quotas and saturation overrides
- [ ] Control plane commands via push channel (pause/resume, drain, rebalance, throttle)
- [ ] Observability: due lag, job latency, retry rates, misfire counts, lease churn metrics
- [ ] Structured logging with correlation fields (tenant_id, schedule_id, job_id, run_id)
- [ ] Job/run history API with filtering
- [ ] Data retention with TTL for completed runs/jobs and dead-letter archival

### Out of Scope

- Redis or other cache tier between memory wheel and DB — two-tier is sufficient
- gRPC transport — WebSocket chosen for executor connections
- Sub-second tick precision — 1-second granularity is the design target
- Mobile or browser client — this is infrastructure, not user-facing
- Workflow orchestration beyond DAG dependencies — this is a scheduler, not Temporal/Airflow
- Container/pod-per-task execution — embedded executors via WebSocket
- Built-in dashboarding UI — export to Prometheus/Grafana
- Schema-per-tenant isolation — logical isolation via tenant_id column is sufficient
- Calendar-based scheduling (business days, holidays) — can be layered via custom trigger types

## Current Milestone: v1.1 Runtime Engine

**Goal:** Build the full runtime engine — time wheel, WebSocket dispatch, DAG resolution, observability, and production hardening.

**Target features:**
- Two-tier time wheel with per-partition memory wheel and DB minute-buckets
- WebSocket dispatch with push-hint/pull-claim pattern
- DAG job dependency resolution at runtime
- Backpressure handling and control plane commands
- Observability, structured logging, history API, and data retention

## Context

Shipped v1.0 with 17,800 LOC Go across 195 files.
Tech stack: Go, PostgreSQL (pgx/pgxpool), chi router, Raft (hashicorp/raft), goose migrations, koanf config.

Architecture:
- **Manager node:** CRUD, validation, versioning, DAG checks, quota enforcement
- **Scheduler node:** Occurrence materialization loop, job dispatch via DB polling
- **Executor (embedded):** Pull jobs from DB via SELECT FOR UPDATE SKIP LOCKED

Key observations from v1.0:
- Correctness-first approach (DB-only dispatch) validated — all 23 requirements satisfied
- Recovery path uses default retry policy (tech debt for v1.1)
- 3 inserted gap-closure phases (3.1, 3.2, 5.1) demonstrate the audit-driven development loop
- All 10 integration gaps from milestone audit closed before shipping

## Constraints

- **Language:** Go — chosen for concurrency primitives and infrastructure ecosystem fit
- **Storage:** PostgreSQL — relational DB for durability, querying, and transactional guarantees
- **Transport:** WebSocket — persistent connections between service and executors (Phase 8)
- **Executor model:** Stateless — executors never touch DB, scheduler owns all DB interaction
- **Throughput:** ~1000 QPS per node with horizontal scale-out
- **Tick Resolution:** 1-second granularity for the memory time wheel
- **Delivery:** At-least-once; exactly-once effects via idempotent handlers

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Go as implementation language | Strong concurrency, infra ecosystem, performance | ✓ Good — 17.8k LOC, clean interfaces |
| PostgreSQL over pluggable storage | Simplicity, ACID transactions, avoid abstraction cost | ✓ Good — pgx/pgxpool, dual pools |
| WebSocket over gRPC | Simpler, HTTP-compatible, sufficient for push-hint pattern | — Pending (Phase 8) |
| Stateless executors (no DB access) | Simpler executor model, scheduler owns all DB interaction, executors are pure workers | — Pending (Phase 8) |
| gorilla/websocket over coder/websocket | Battle-tested (K8s, Grafana, ArgoCD), unarchived, serialized write-pump eliminates concurrent-write concern | — Pending (Phase 8) |
| Two-tier time wheel (memory + DB) | Balances performance with simplicity, avoids Redis dependency | — Pending (Phase 6) |
| Per-partition wheels (not per-node) | Clean ownership isolation, simpler rebalance reasoning | — Pending (Phase 6) |
| 1-second tick resolution | Sufficient for use cases, avoids sub-second complexity | — Pending (Phase 6) |
| DB reload + reconcile on rebalance | Authoritative rebuild without needing snapshot transfer | — Pending (Phase 6) |
| Multi-tenancy from v1 | Core to the design, retrofitting isolation is harder | ✓ Good — tenant_id everywhere, quotas enforced |
| 1-minute DB buckets | Fine enough for promotion, manageable row counts | — Pending (Phase 6) |
| Hand-written pgx queries over sqlc | Direct control, interface-based testing, no codegen dependency | ✓ Good — clean repository layer |
| Raft for cluster membership | Consistent hashing ring for partition assignment | ✓ Good — hashicorp/raft, BoltDB/TCP |
| Convention-based FencedExec | Caller writes WHERE fencing_token, helper checks RowsAffected | ✓ Good — simple, consistent |
| DB-only dispatch before time wheel | Prove correctness first, optimize later | ✓ Good — all flows verified |
| DAG definition in Phase 3, resolution in Phase 8 | Separate creation-time validation from runtime enforcement | ✓ Good — cycle detection works |
| DispatchRequest wrapper over schema change | Avoid adding RetryConfig/HandlerRef columns to jobs | ⚠️ Revisit — HandlerRef needed on jobs (added in 5.1) |
| Passive rebalancing (TTL expiry) | Avoid explicit release calls, simpler shutdown | ✓ Good — natural partition handoff |

---
*Last updated: 2026-02-25 after v1.1 requirements and roadmap defined*
