# Tick Engine

## What This Is

A distributed scheduling system built in Go with a full runtime engine: cron/one-time/interval schedules, partition-based leasing, two-tier time wheel dispatch, WebSocket executor connections, DAG job dependencies, backpressure handling, operator control plane, and data retention. Multi-tenant isolated with at-least-once delivery. All tech debt from v1.0/v1.1 resolved — race-free concurrency, SQL-level fencing, unified dispatch abstraction. Runs as a standalone service with PostgreSQL as the durable store.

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
- ✓ Two-tier time wheel: per-partition memory wheel (1s tick) + DB minute-buckets (source of truth) — v1.1
- ✓ Tunable promotion window per node for memory wheel lookahead (default 2min) — v1.1
- ✓ DB reload + reconcile on partition rebalance (rebuild wheel from DB, reconcile in-flight jobs) — v1.1
- ✓ WebSocket persistent connections between scheduler and embedded executors — v1.1
- ✓ Push-hint / pull-claim dispatch pattern (hints are best-effort, DB lease is authoritative) — v1.1
- ✓ DAG-style job dependencies with runtime resolution (all/any/threshold gates) — v1.1
- ✓ Backpressure handling with per-tenant queue depth throttling and hysteresis — v1.1
- ✓ Control plane commands via WebSocket push channel (pause/resume, drain) — v1.1
- ✓ Observability: due lag, job latency, retry rates, misfire counts, lease churn, queue depth metrics — v1.1
- ✓ Structured logging with correlation fields (tenant_id, schedule_id, job_id, run_id) — v1.1
- ✓ Job/run history API with cursor-based pagination and 5 filter dimensions — v1.1
- ✓ Data retention with configurable TTLs for completed runs/jobs, dead-letter, and audit log — v1.1
- ✓ Recovery path carries schedule-configured retry policy (RetryConfigLoader interface) — v1.2
- ✓ Occurrences table has version column matching domain model — v1.2
- ✓ Materializer uses SQL-level FencedExec with typed StaleFencingTokenError — v1.2
- ✓ In-process dispatcher decrements QueueDepthTracker on completion — v1.2
- ✓ ExecutorHub field access is race-free (channel-based request/response pattern) — v1.2
- ✓ DAG sweep/reaper goroutines join cleanly on shutdown via done-channel join — v1.2
- ✓ In-process and WebSocket dispatch paths share unified JobDispatcher abstraction — v1.2

### Active

(None — all requirements through v1.2 validated)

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
- Data passing between dependent jobs (XCom-style) — jobs communicate through external stores
- Job preemption — complexity not justified; jobs complete or fail
- Automated scaling decisions in control plane — operator-driven, not autonomous

## Context

Shipped v1.2 with 33,549 LOC Go (+1,596 from v1.1).
Tech stack: Go, PostgreSQL (pgx/pgxpool), chi router, Raft (hashicorp/raft), goose migrations, koanf config, gorilla/websocket v1.5.3, prometheus/client_golang v1.21.1, go.uber.org/goleak.

Architecture:
- **Manager node:** CRUD, validation, versioning, DAG checks, quota enforcement
- **Scheduler node:** Occurrence materialization, time wheel dispatch, backpressure monitoring, DAG resolution, data retention
- **Executor (embedded):** Stateless WebSocket client — receives hints, claims jobs from DB, reports results
- **Ops server:** Prometheus /metrics, /healthz, /readyz on separate port

Key observations from v1.2:
- All known tech debt from v1.0/v1.1 resolved in 3 targeted phases (7 plans, 0.58 hours)
- Channel-based hub conversion eliminated all WS data races and enabled goleak leak detection
- Unified JobDispatcher interface replaced ad-hoc dispatch wiring with clean abstraction
- SQL-level fencing with typed error wrapping provides better split-brain diagnostics
- Two minor items remain: failJobNoHandler depth counter leak (edge case) and unused ErrVersionConflict sentinel (reserved)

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
| WebSocket over gRPC | Simpler, HTTP-compatible, sufficient for push-hint pattern | ✓ Good — clean push-hint/pull-claim, reconnect with backoff |
| Stateless executors (no DB access) | Simpler executor model, scheduler owns all DB interaction, executors are pure workers | ✓ Good — executors are pure workers, all persistence in scheduler |
| gorilla/websocket over coder/websocket | Battle-tested (K8s, Grafana, ArgoCD), unarchived, serialized write-pump eliminates concurrent-write concern | ✓ Good — hub pattern, single goroutine + channels |
| Two-tier time wheel (memory + DB) | Balances performance with simplicity, avoids Redis dependency | ✓ Good — 60-slot circular buffer, configurable promotion |
| Per-partition wheels (not per-node) | Clean ownership isolation, simpler rebalance reasoning | ✓ Good — clean rebalance via OnPartitionAcquired/Lost |
| 1-second tick resolution | Sufficient for use cases, avoids sub-second complexity | ✓ Good — matches design target |
| DB reload + reconcile on rebalance | Authoritative rebuild without needing snapshot transfer | ✓ Good — grace period + recovery scan |
| Multi-tenancy from v1 | Core to the design, retrofitting isolation is harder | ✓ Good — tenant_id everywhere, quotas enforced |
| 1-minute DB buckets | Fine enough for promotion, manageable row counts | ✓ Good — indexed minute_bucket column for promotion queries |
| Hysteresis backpressure | Dual thresholds + hold time prevent oscillation | ✓ Good — clean state machine, per-tenant + global ceiling |
| Cursor-based pagination | Stable ordering without COUNT(*) OVER() on hash-partitioned tables | ✓ Good — (scheduled_time, job_id) composite key |
| Batched DELETE retention | IN (SELECT ... LIMIT) pattern bounds memory and lock duration | ✓ Good — lease-coordinated singleton reaper |
| Hand-written pgx queries over sqlc | Direct control, interface-based testing, no codegen dependency | ✓ Good — clean repository layer |
| Raft for cluster membership | Consistent hashing ring for partition assignment | ✓ Good — hashicorp/raft, BoltDB/TCP |
| Convention-based FencedExec | Caller writes WHERE fencing_token, helper checks RowsAffected | ✓ Good — simple, consistent |
| DB-only dispatch before time wheel | Prove correctness first, optimize later | ✓ Good — all flows verified |
| DAG definition in Phase 3, resolution in Phase 8 | Separate creation-time validation from runtime enforcement | ✓ Good — cycle detection works |
| DispatchRequest wrapper over schema change | Avoid adding RetryConfig/HandlerRef columns to jobs | ⚠️ Revisit — HandlerRef needed on jobs (added in 5.1) |
| Passive rebalancing (TTL expiry) | Avoid explicit release calls, simpler shutdown | ✓ Good — natural partition handoff |
| RetryConfigLoader interface for recovery | Minimal-fetch pattern — load only retry config, not full schedule | ✓ Good — clean separation, nil-fallback preserves at-least-once |
| SQL-level fencing over pre-check | Convention-based WHERE fencing_token in INSERT/UPDATE | ✓ Good — stale writes rejected atomically at SQL level |
| Channel-based ExecutorHub | Single goroutine ownership eliminates all shared-state races | ✓ Good — zero -race reports, hubRequest pattern |
| Done-channel goroutine join | Shutdown() cancels + waits on done with timeout | ✓ Good — ShutdownTimeoutError detects stuck goroutines |
| JobDispatcher interface | Unified Dispatch(ctx, DispatchRequest) error for both transports | ✓ Good — compile-time interface checks, clean caller migration |
| SetDepthTracker setter injection | Backward-compatible field addition without constructor change | ✓ Good — follows existing SetCompletionHook pattern |

---
*Last updated: 2026-03-02 after v1.2 milestone*
