# Tick Engine

## What This Is

A distributed scheduling system built in Go that supports dynamic high-volume scheduled tasks (e.g., order cancellations) and cron-like jobs with DAG-style dependencies. It runs as a standalone service with embedded executors connected via persistent WebSocket connections. Designed to replace existing internal schedulers (Quartz, cron, etc.) with a horizontally scalable, multi-tenant solution targeting ~1000 QPS per node.

## Core Value

Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing — correctness over latency.

## Requirements

### Validated

(None yet — ship to validate)

### Active

- [ ] Multi-tenant scheduling with full tenant isolation, quotas, and resource policies
- [ ] One-time, cron, and interval schedule types with timezone support
- [ ] DAG-style job dependencies with all/any/threshold resolution and timeout policies
- [ ] Two-tier time wheel: per-partition memory wheel (1-second tick) + DB minute-buckets (source of truth)
- [ ] Tunable promotion window per node for memory wheel lookahead
- [ ] Horizontal scale-out via partition-based leasing with heartbeats and fencing tokens
- [ ] DB reload + reconcile on partition rebalance (rebuild wheel from DB, reconcile in-flight jobs)
- [ ] WebSocket persistent connections between scheduler service and embedded executors
- [ ] Push-hint / pull-claim dispatch pattern (hints are best-effort, DB lease is authoritative)
- [ ] Per-task configurable failure policies (retry with backoff, fail fast, dead-letter)
- [ ] Idempotent occurrence materialization and job execution via dedupe keys
- [ ] Misfire policies: skip, fire_now, catch_up, next_only, clamp — with grace window
- [ ] Backpressure handling with tenant quotas and saturation overrides
- [ ] Control plane commands via push channel (pause/resume, drain, rebalance, throttle)
- [ ] Observability: due lag, job latency, retry rates, misfire counts, lease churn metrics
- [ ] Tracing: schedule → occurrence → job → run chain
- [ ] Audit log for schedule changes and manual interventions
- [ ] Optimistic version checks on schedule updates, compare-and-swap on job state transitions
- [ ] Data retention with TTL for completed runs/jobs and dead-letter archival
- [ ] PostgreSQL as durable store

### Out of Scope

- Redis or other cache tier between memory wheel and DB — two-tier is sufficient
- gRPC transport — WebSocket chosen for executor connections
- Sub-second tick precision — 1-second granularity is the design target
- Mobile or browser client — this is infrastructure, not user-facing
- Workflow orchestration beyond DAG dependencies — this is a scheduler, not Temporal/Airflow

## Context

The project has a comprehensive design document (`concepts.md`) covering core objects, schema definitions, operational semantics, state machines, failure modes, and implementation guidance. This serves as the authoritative specification for v1 implementation.

The architecture splits into three service roles:
- **Manager node:** CRUD, validation, versioning, DAG checks, quota enforcement
- **Scheduler node:** Occurrence materialization loop, time wheel management, job dispatch
- **Executor (embedded):** Pull jobs via WebSocket, execute handlers, report results

Key architectural decisions from the concepts doc:
- Partition by `hash(tenant_id, schedule_id)` or `hash(tenant_id, partition_key)`
- Lease-based partition ownership with TTL, renewal, and fencing tokens
- Dependency resolver co-located with scheduler workers or standalone
- DB is always source of truth; memory wheel is a performance cache

## Constraints

- **Language:** Go — chosen for concurrency primitives and infrastructure ecosystem fit
- **Storage:** PostgreSQL — relational DB for durability, querying, and transactional guarantees
- **Transport:** WebSocket — persistent connections between service and executors
- **Throughput:** ~1000 QPS per node with horizontal scale-out
- **Tick Resolution:** 1-second granularity for the memory time wheel
- **Delivery:** At-least-once; exactly-once effects via idempotent handlers

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Go as implementation language | Strong concurrency, infra ecosystem, performance | — Pending |
| PostgreSQL over pluggable storage | Simplicity, ACID transactions, avoid abstraction cost | — Pending |
| WebSocket over gRPC | Simpler, HTTP-compatible, sufficient for push-hint pattern | — Pending |
| Two-tier time wheel (memory + DB) | Balances performance with simplicity, avoids Redis dependency | — Pending |
| Per-partition wheels (not per-node) | Clean ownership isolation, simpler rebalance reasoning | — Pending |
| 1-second tick resolution | Sufficient for use cases, avoids sub-second complexity | — Pending |
| DB reload + reconcile on rebalance | Authoritative rebuild without needing snapshot transfer | — Pending |
| Multi-tenancy from v1 | Core to the design, retrofitting isolation is harder | — Pending |
| 1-minute DB buckets | Fine enough for promotion, manageable row counts | — Pending |

---
*Last updated: 2026-02-21 after initialization*
