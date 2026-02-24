# Roadmap: Tick Engine

## Overview

Tick Engine goes from empty repository to a production-ready distributed scheduling system in 9 phases. The build order follows the system's own dependency chains: schema and domain types first (everything depends on them), partition leasing second (every data plane operation is lease-gated), then the control plane API, occurrence materialization, and executor pull loop to establish a correct end-to-end path. Only after correctness is proven do we layer on the time wheel optimization, WebSocket transport, DAG dependency resolution, and observability. Each phase delivers a testable, coherent capability that the next phase builds on.

## Phases

**Phase Numbering:**
- Integer phases (1, 2, 3): Planned milestone work
- Decimal phases (2.1, 2.2): Urgent insertions (marked with INSERTED)

Decimal phases appear between their surrounding integers in numeric order.

- [x] **Phase 1: Schema and Domain Foundation** - Database schema, Go domain types, configuration, and connection pooling
- [x] **Phase 2: Partition Lease Infrastructure** - Lease-based partition ownership with fencing tokens and split-brain prevention
- [x] **Phase 3: Schedule Management API** - Control plane for schedule CRUD, tenant isolation, quotas, DAG validation, and audit logging (completed 2026-02-22)
- [x] **Phase 3.1: Cross-Phase Integration Wiring** - INSERTED — Wire partition_id into schedule creation, implement main.go startup, thread lease pool to LeaseStore (completed 2026-02-23)
- [x] **Phase 3.2: v1.0 Integration Polish** - INSERTED — Wire DebugHandler to HTTP mux, implement NodeID auto-generation, fix stale config comment (closes INT-DEBUG-01, INT-CONFIG-01) (completed 2026-02-23)
- [x] **Phase 4: Occurrence Materialization** - Scheduler loop that materializes occurrences, applies misfire policies, and creates jobs from schedules (completed 2026-02-23)
- [x] **Phase 5: Job Execution** - Executor pull loop with at-least-once delivery, retry engine, timeout enforcement, and dead-letter queue (completed 2026-02-24)
- [x] **Phase 5.1: HandlerRef Persistence Fix** - INSERTED — Set HandlerRef on Job creation in materializer and dead-letter replay so recovery/retry/replay dispatch correctly (completed 2026-02-24)
- [ ] **Phase 6: Time Wheel and Dispatch Optimization** - Per-partition memory time wheel with DB promotion, rebuild on rebalance, and sub-second dispatch latency
- [ ] **Phase 7: WebSocket Transport and Control** - Push-hint delivery, executor connection management, control commands, and tenant priority/backpressure
- [ ] **Phase 8: DAG Dependency Resolution** - Runtime dependency enforcement so upstream jobs gate downstream dispatch
- [ ] **Phase 9: Observability and Operations** - Prometheus metrics, structured logging, job history API, and misfire/backpressure instrumentation

## Phase Details

### Phase 1: Schema and Domain Foundation
**Goal**: The database schema and Go domain layer exist as the single source of truth that all subsequent phases build on
**Depends on**: Nothing (first phase)
**Requirements**: (None -- foundational infrastructure enabling all other requirements)
**Success Criteria** (what must be TRUE):
  1. All core database tables (tenants, schedules, schedule_states, occurrences, jobs, runs, leases, dead_letters, audit_log) exist with correct columns, constraints, partial indexes, and foreign keys
  2. Go domain structs for all entities compile and include state machine enums, validation logic, and ULID-based ID generation
  3. Database migrations run forward and backward cleanly against a real PostgreSQL instance via goose
  4. Connection pool initializes with separate pools for lease renewals vs. general queries
  5. Application configuration loads from environment/file with defaults for all required settings
**Plans**: 3 plans

Plans:
- [x] 01-01-PLAN.md — Project scaffold + SQL migrations (Go module, dependencies, 10 migration files)
- [x] 01-02-PLAN.md — Domain types + state machines via TDD (all entity structs, FSM transitions, tests)
- [x] 01-03-PLAN.md — Configuration + storage infrastructure (TOML/env config, dual connection pools, migration runner)

### Phase 2: Partition Lease Infrastructure
**Goal**: Scheduler nodes can acquire, hold, and release partition leases with fencing tokens that prevent split-brain corruption
**Depends on**: Phase 1
**Requirements**: EXEC-08, FAIL-02, FAIL-04
**Success Criteria** (what must be TRUE):
  1. A scheduler node can acquire ownership of a partition via atomic compare-and-swap, receiving a monotonically increasing fencing token
  2. Lease renewal keeps ownership alive; if a node stops renewing, its leases expire and other nodes can acquire them
  3. Every state-mutating database write validates the fencing token; writes with stale tokens fail and the node stops processing that partition
  4. Adding or removing scheduler nodes triggers partition rebalancing that redistributes ownership without data loss
**Plans**: 4 plans

Plans:
- [x] 02-01-PLAN.md — Schema migration (partition_id columns) + config updates + FNV-1a partition hasher
- [x] 02-02-PLAN.md — Lease store + FencedExec helper via TDD (acquire, renew, release, fencing)
- [x] 02-03-PLAN.md — Raft cluster membership + consistent hashing ring for partition assignment
- [x] 02-04-PLAN.md — Lease lifecycle manager (renewal loop, rebalancing, shutdown) + debug endpoint

### Phase 3: Schedule Management API
**Goal**: Users can create, manage, and inspect schedules through a REST API with full tenant isolation, quotas, and audit trail
**Depends on**: Phase 1
**Requirements**: SCHED-01, SCHED-02, SCHED-03, SCHED-05, SCHED-07, TENT-01, TENT-02, DEPS-02, OBSV-04
**Success Criteria** (what must be TRUE):
  1. User can create cron, one-time, and interval schedules via API with timezone configuration, and retrieve/update/pause/resume/delete them
  2. Schedules created by one tenant are invisible and inaccessible to other tenants
  3. Per-tenant quotas (max schedules, max concurrent jobs, QPS) are enforced; requests exceeding quotas are rejected with clear error responses
  4. API rejects schedule definitions containing dependency cycles at creation time
  5. Every schedule change (create, update, delete, pause, resume) is recorded in an immutable audit log queryable by tenant
**Plans**: 5 plans

Plans:
- [x] 03-01-PLAN.md — Schema migration + domain model extensions + new Go dependencies
- [x] 03-02-PLAN.md — Repository layer (schedule, tenant, audit, quota, idempotency)
- [x] 03-03-PLAN.md — HTTP transport foundation (chi server, middleware, request/response helpers)
- [x] 03-04-PLAN.md — Service layer with DAG cycle detection (TDD) + quota + audit
- [x] 03-05-PLAN.md — HTTP handlers + route wiring + batch endpoint

### Phase 3.1: Cross-Phase Integration Wiring
**Goal**: All cross-phase integration gaps from the v1.0 milestone audit are closed — partition assignment works, the application starts, and lease isolation is correct
**Depends on**: Phase 3
**Requirements**: EXEC-08 (partition wiring), FAIL-02 (lease pool isolation)
**Gap Closure**: Closes INT-01, INT-02, INT-03 from v1.0-MILESTONE-AUDIT.md
**Success Criteria** (what must be TRUE):
  1. `service.CreateCronSchedule` (and other schedule creation paths) call `partition.PartitionID(tenantID, key)` and persist the result — schedules are distributed across partitions, not all on partition 0
  2. `cmd/tick-engine/main.go` wires the full startup sequence: config → pools → migrations → partition bootstrap → lease manager → API dependencies → router → HTTP server
  3. `api.NewDependencies` (or equivalent wiring) passes the dedicated lease pool from `postgres.Pools.Lease` to `partition.LeaseStore`, not the general pool
**Plans**: 2 plans

Plans:
- [x] 03.1-01-PLAN.md — Partition assignment wiring + pool isolation + config extensions
- [x] 03.1-02-PLAN.md — main.go startup/shutdown + readiness probe

### Phase 3.2: v1.0 Integration Polish
**Goal**: All non-critical integration gaps from the v1.0 milestone audit are closed — debug endpoint is accessible, NodeID auto-generates for multi-node, and stale documentation is corrected
**Depends on**: Phase 3.1
**Requirements**: EXEC-08 (polish — already satisfied)
**Gap Closure**: Closes INT-DEBUG-01, INT-CONFIG-01 from v1.0-MILESTONE-AUDIT.md
**Success Criteria** (what must be TRUE):
  1. `GET /debug/leases` returns partition lease state (DebugHandler wired to HTTP mux)
  2. `cfg.Cluster.NodeID` is auto-generated (e.g., hostname or UUID) when left empty, matching the documentation claim in config.go
  3. `config.go` RenewInterval comment accurately reflects the 5s default (stale 10s comment fixed)
**Plans**: 1 plan

Plans:
- [x] 03.2-01-PLAN.md — Wire debug endpoint, implement NodeID auto-generation, fix stale comment

### Phase 4: Occurrence Materialization
**Goal**: The scheduler loop reliably materializes occurrences from schedule definitions and creates jobs, correctly handling timezones, DST transitions, and misfires
**Depends on**: Phase 2, Phase 3
**Requirements**: SCHED-04, SCHED-06, EXEC-06
**Success Criteria** (what must be TRUE):
  1. Cron and interval schedules produce occurrences at the correct wall-clock times, including across DST spring-forward and fall-back transitions
  2. When occurrences are missed (node downtime, delay), the configured misfire policy (skip, fire_now, catch_up, next_only, clamp) is applied correctly with the grace window
  3. Every materialized job carries a framework-generated idempotency key; duplicate materialization attempts for the same occurrence are rejected
  4. The materialization loop runs continuously, processing all partitions owned by the node, and advances next_fire_time after each materialization
**Plans**: 3 plans

Plans:
- [x] 04-01-PLAN.md — DST-aware occurrence computation + misfire policy engine (TDD)
- [x] 04-02-PLAN.md — Occurrence and job repository layer with idempotent inserts
- [x] 04-03-PLAN.md — Materializer service loop + main.go wiring

### Phase 5: Job Execution
**Goal**: Jobs are claimed and executed by distributed workers with at-least-once delivery, configurable retries, timeout enforcement, and dead-letter handling
**Depends on**: Phase 4
**Requirements**: EXEC-01, EXEC-02, EXEC-03, EXEC-04, EXEC-07, FAIL-01, FAIL-03, FAIL-05
**Success Criteria** (what must be TRUE):
  1. Executors claim queued jobs from the database using SELECT FOR UPDATE SKIP LOCKED; every job is delivered at least once even if executors crash mid-execution
  2. Failed jobs retry according to their configured policy (exponential backoff with jitter, max attempts, retry window); different tasks can have different retry configurations
  3. Jobs exceeding their configured timeout are marked as failed and become available for retry or dead-lettering
  4. Jobs exhausting all retries move to the dead-letter queue with full context (error, attempt history) for inspection and manual replay
  5. When a scheduler node dies, its partitions are reassigned and in-flight work is recovered by other nodes without manual intervention
**Plans**: 5 plans

Plans:
- [x] 05-01-PLAN.md — Schema migration + Handler interface + Retry engine (TDD)
- [x] 05-02-PLAN.md — Job/Run/DeadLetter repository layer for execution lifecycle
- [x] 05-03-PLAN.md — Dispatcher service with heartbeat, timeout, recovery scanner
- [x] 05-04-PLAN.md — Dead-letter API + Materializer-Dispatcher wiring + main.go lifecycle
- [x] 05-05-PLAN.md — Gap closure: Wire HandlerRef through domain.Job for recovery re-dispatch

### Phase 5.1: HandlerRef Persistence Fix
**Goal**: All code paths that create `domain.Job` instances set `HandlerRef` so that recovery, retry, and dead-letter replay dispatch correctly
**Depends on**: Phase 5
**Requirements**: EXEC-07, FAIL-01, FAIL-03
**Gap Closure**: Closes remaining gaps from v1.0-MILESTONE-AUDIT.md — materializer.buildJob and DeadLetterService.Replay/BulkReplay do not set HandlerRef; ReplayInTx INSERT omits handler_ref column
**Success Criteria** (what must be TRUE):
  1. `materializer.buildJob` sets `HandlerRef: def.HandlerRef` on the `domain.Job` struct, so the value is persisted to DB and available for recovery/retry re-dispatch
  2. `DeadLetterService.Replay` and `BulkReplay` set `HandlerRef: def.HandlerRef` on `newJob`
  3. `DeadLetterRepository.ReplayInTx` INSERT includes `handler_ref` column bound to `newJob.HandlerRef`
  4. Replayed dead-letter jobs can be claimed and dispatched by the executor (no re-dead-lettering)
  5. Recovery-scanned jobs from DB carry correct HandlerRef for Dispatcher routing
**Plans**: 1 plan

Plans:
- [x] 05.1-01-PLAN.md — Fix HandlerRef in materializer.buildJob, DeadLetterService.Replay/BulkReplay, and ReplayInTx SQL INSERT + add test coverage

### Phase 6: Time Wheel and Dispatch Optimization
**Goal**: A per-partition memory time wheel reduces dispatch latency from poll-interval to near-zero while maintaining DB as the authoritative source of truth
**Depends on**: Phase 5
**Requirements**: FAIL-06
**Success Criteria** (what must be TRUE):
  1. Each owned partition has a memory time wheel with 1-second resolution that fires jobs at their scheduled time without waiting for a DB poll cycle
  2. The promotion loop loads upcoming occurrences from DB minute-buckets into the memory wheel on a tunable lookahead window
  3. When a partition is acquired (or rebalanced), the time wheel is rebuilt from DB state and in-flight jobs are reconciled -- no jobs are lost or double-fired
  4. The time wheel is a performance optimization only: if it fails or is empty, the system falls back to DB-polling and jobs still fire correctly
**Plans**: TBD

Plans:
- [ ] 06-01: TBD
- [ ] 06-02: TBD

### Phase 7: WebSocket Transport and Control
**Goal**: Schedulers push dispatch hints to executors over persistent WebSocket connections and operators can issue control commands for tenant management
**Depends on**: Phase 5, Phase 6
**Requirements**: EXEC-05, TENT-03, TENT-04
**Success Criteria** (what must be TRUE):
  1. When the time wheel fires a job, a push-hint is sent to connected executors via WebSocket; executors still claim jobs authoritatively from DB (hint is best-effort)
  2. Executors maintain persistent WebSocket connections with automatic reconnect (exponential backoff + jitter); stale/half-open connections are detected and evicted
  3. Tenants have configurable priority levels that affect dispatch ordering -- higher-priority tenant jobs are dispatched before lower-priority ones
  4. When a tenant becomes saturated (exceeding concurrent job limits), it automatically switches to aggressive misfire policies without degrading other tenants
**Plans**: TBD

Plans:
- [ ] 07-01: TBD
- [ ] 07-02: TBD
- [ ] 07-03: TBD

### Phase 8: DAG Dependency Resolution
**Goal**: Jobs with upstream dependencies wait until those dependencies complete before becoming eligible for dispatch
**Depends on**: Phase 5
**Requirements**: DEPS-01
**Success Criteria** (what must be TRUE):
  1. When a schedule defines Job A as a dependency of Job B, Job B does not dispatch until Job A completes successfully
  2. Failed upstream jobs propagate failure to dependent downstream jobs according to the dependency policy
  3. The dependency resolver processes completion events and releases downstream jobs with bounded latency (does not accumulate unbounded backlog)
**Plans**: TBD

Plans:
- [ ] 08-01: TBD
- [ ] 08-02: TBD

### Phase 9: Observability and Operations
**Goal**: Operators can monitor system health, query job history, and diagnose issues through metrics, structured logs, and a history API
**Depends on**: Phase 5
**Requirements**: OBSV-01, OBSV-02, OBSV-03, OBSV-05
**Success Criteria** (what must be TRUE):
  1. Prometheus endpoint exposes metrics for due lag, queue depth, error rates, lease churn, and connection counts -- sufficient to power a Grafana dashboard
  2. All log entries include structured fields (tenant_id, schedule_id, job_id, run_id, partition_id) enabling correlation across the schedule-to-run chain
  3. User can query job and run history via API with filters for tenant, schedule, status, and time range
  4. Metrics specifically track misfire counts broken down by policy type, and backpressure events broken down by tenant
**Plans**: TBD

Plans:
- [ ] 09-01: TBD
- [ ] 09-02: TBD

## Progress

**Execution Order:**
Phases execute in numeric order: 1 -> 2 -> 3 -> 3.1 -> 3.2 -> 4 -> 5 -> 5.1 -> 6 -> 7 -> 8 -> 9
Note: Phase 3 depends only on Phase 1 (not Phase 2), so Phases 2 and 3 could theoretically overlap.
Phases 3.1 and 3.2 are INSERTED gap closure phases that must complete before Phase 4.
Phase 5.1 is an INSERTED gap closure phase that must complete before Phase 6.
Phases 7, 8, and 9 all depend on Phase 5 but are independent of each other.

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Schema and Domain Foundation | 3/3 | Complete | 2026-02-21 |
| 2. Partition Lease Infrastructure | 4/4 | Complete    | 2026-02-21 |
| 3. Schedule Management API | 5/5 | Complete    | 2026-02-22 |
| 3.1. Cross-Phase Integration Wiring | 2/2 | Complete    | 2026-02-23 |
| 3.2. v1.0 Integration Polish | 1/1 | Complete    | 2026-02-23 |
| 4. Occurrence Materialization | 3/3 | Complete | 2026-02-23 |
| 5. Job Execution | 5/5 | Complete | 2026-02-24 |
| 5.1. HandlerRef Persistence Fix | 1/1 | Complete | 2026-02-24 |
| 6. Time Wheel and Dispatch Optimization | 0/? | Not started | - |
| 7. WebSocket Transport and Control | 0/? | Not started | - |
| 8. DAG Dependency Resolution | 0/? | Not started | - |
| 9. Observability and Operations | 0/? | Not started | - |
