# Tick Engine

## What This Is

A distributed scheduling system built in Go with a full runtime engine: cron/one-time/interval schedules, partition-based leasing, two-tier time wheel dispatch, WebSocket executor connections, DAG job dependencies, backpressure handling, operator control plane, and data retention. Multi-tenant isolated with at-least-once delivery. Runs as a standalone service with PostgreSQL as the durable store.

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

### Active

- [ ] Recovery path carries schedule-configured retry policy (not default)
- [ ] Occurrences table has version column matching domain model
- [ ] Materializer uses SQL-level FencedExec instead of pre-check fencing
- [ ] In-process dispatcher decrements QueueDepthTracker on completion
- [ ] ExecutorHub field access is race-free (all WS tests pass under -race)
- [ ] DAG sweep/reaper goroutines join cleanly on shutdown via wg.Wait()
- [ ] In-process and WebSocket dispatch paths share unified abstraction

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

Shipped v1.1 with 31,953 LOC Go (+14,153 from v1.0).
Tech stack: Go, PostgreSQL (pgx/pgxpool), chi router, Raft (hashicorp/raft), goose migrations, koanf config, gorilla/websocket v1.5.3, prometheus/client_golang v1.21.1.

Architecture:
- **Manager node:** CRUD, validation, versioning, DAG checks, quota enforcement
- **Scheduler node:** Occurrence materialization, time wheel dispatch, backpressure monitoring, DAG resolution, data retention
- **Executor (embedded):** Stateless WebSocket client — receives hints, claims jobs from DB, reports results
- **Ops server:** Prometheus /metrics, /healthz, /readyz on separate port

Key observations from v1.1:
- Audit-driven gap closure continues to work well (2 inserted phases: 9.1, 13)
- All 26 requirements satisfied across 9 phases in 3 days
- Backpressure wiring required a separate phase because components were built but not instantiated in main.go
- In-process dispatcher fallback path and WS path need unified abstraction (tech debt)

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

---
*Last updated: 2026-02-27 after v1.2 milestone start*
