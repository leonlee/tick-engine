# Roadmap: Tick Engine

## Milestones

- ✅ **v1.0 MVP** -- Phases 1-5.1 (shipped 2026-02-24)
- 🚧 **v1.1 Runtime Engine** -- Phases 6-12 (in progress)

## Phases

<details>
<summary>v1.0 MVP (Phases 1-5.1) -- SHIPPED 2026-02-24</summary>

- [x] Phase 1: Schema and Domain Foundation (3/3 plans) -- completed 2026-02-21
- [x] Phase 2: Partition Lease Infrastructure (4/4 plans) -- completed 2026-02-21
- [x] Phase 3: Schedule Management API (5/5 plans) -- completed 2026-02-22
- [x] Phase 3.1: Cross-Phase Integration Wiring (2/2 plans) -- completed 2026-02-23 (INSERTED)
- [x] Phase 3.2: v1.0 Integration Polish (1/1 plan) -- completed 2026-02-23 (INSERTED)
- [x] Phase 4: Occurrence Materialization (3/3 plans) -- completed 2026-02-23
- [x] Phase 5: Job Execution (5/5 plans) -- completed 2026-02-24
- [x] Phase 5.1: HandlerRef Persistence Fix (1/1 plan) -- completed 2026-02-24 (INSERTED)

**8 phases, 24 plans, 51 tasks, 23/23 requirements**
See: milestones/v1.0-ROADMAP.md for full details

</details>

### v1.1 Runtime Engine

**Milestone Goal:** Build the full runtime engine -- time wheel, WebSocket dispatch, DAG resolution, observability, and production hardening. PostgreSQL remains source of truth; all memory structures rebuild from DB on restart or rebalance. Executors are stateless and never touch DB; scheduler owns all DB interaction.

**Phase Numbering:**
- Integer phases (6, 7, 8...): Planned milestone work
- Decimal phases (7.1, 7.2): Urgent insertions (marked with INSERTED)

- [x] **Phase 6: Observability Foundation** - Prometheus metrics registry, structured logging correlation, and /metrics endpoint as cross-cutting foundation for all subsequent phases
- [x] **Phase 7: Two-Tier Time Wheel** - Per-partition memory wheel with 1-second tick, DB minute-bucket promotion, configurable lookahead, and rebalance reconciliation
- [x] **Phase 8: WebSocket Dispatch and Control Plane** - Persistent executor connections, push-hint/pull-claim dispatch, result reporting, reconnection handling, and operator control commands
- [x] **Phase 9: DAG Runtime Resolution** - Dependency state tracking with all/any/threshold gates, completion propagation, and timeout-based failure detection
- [x] **Phase 9.1: Integration & Metrics Polish** - Wire uncalled metrics, fix gauge accounting, replace string literals with domain constants, add correlation logging, and fix shutdown race (INSERTED — gap closure)
- [x] **Phase 10: Backpressure** - Materializer queue-depth throttling, executor capacity tracking, and hysteresis-based backpressure with tenant isolation (completed 2026-02-26)
- [x] **Phase 11: History API** - Job and run history querying with filtering by tenant, schedule, status, and time range (completed 2026-02-26)
- [x] **Phase 12: Data Retention** - TTL-based cleanup for completed jobs/runs, dead-letter entries, and audit log with configurable per-table retention periods (completed 2026-02-27)
- [x] **Phase 13: Backpressure & Metrics Wiring** - Wire backpressure components into main.go production path and fix QueueDepth label mismatch (gap closure from milestone audit) (completed 2026-02-27)

## Phase Details

### Phase 6: Observability Foundation
**Goal**: Every component emits structured, correlated logs and labeled Prometheus metrics from its first line of code -- observability is the foundation, not an afterthought
**Depends on**: Nothing (cross-cutting, must precede all other v1.1 phases)
**Requirements**: OBSV-01, OBSV-02, OBSV-03, OBSV-04
**Success Criteria** (what must be TRUE):
  1. Prometheus /metrics endpoint returns due lag, job latency, retry rate, misfire count, and lease churn metrics when scraped
  2. All hot-path log lines (materializer, dispatcher, recovery) include tenant_id, schedule_id, job_id, and run_id as structured fields
  3. Queue depth and WebSocket connection count are exposed as Prometheus gauges (WebSocket gauge registered but zero until Phase 8)
  4. Attempting to register a metric with a label not on the allowlist fails at startup (prevents cardinality explosion)
**Plans**: 3 plans

Plans:
- [ ] 06-01-PLAN.md — Metrics registry with allowlist enforcement, metric definitions, and ops HTTP server
- [ ] 06-02-PLAN.md — Context-based structured logging, hot-path instrumentation, and main.go wiring
- [ ] 06-03-PLAN.md — Gap closure: add partition_id to recovery scanner per-job correlation context

### Phase 7: Two-Tier Time Wheel
**Goal**: The scheduler dispatches due jobs from a per-partition memory wheel instead of polling the DB every tick, while DB minute-buckets remain the authoritative source of truth
**Depends on**: Phase 6 (metrics and logging instrumentation)
**Requirements**: TWHL-01, TWHL-02, TWHL-03, TWHL-04
**Success Criteria** (what must be TRUE):
  1. Each partition's memory wheel fires due jobs every 1-second tick via a 60-slot circular buffer without DB queries on the hot path
  2. DB minute-buckets are promoted into the memory wheel based on a configurable lookahead window (default 2 minutes)
  3. After a partition rebalance, the new owner rebuilds its memory wheel from DB and reconciles in-flight jobs using misfire policies -- no jobs are lost or double-fired
  4. A paused or cancelled schedule that was already promoted into the wheel does not fire (mandatory DB re-check before dispatch)
**Plans**: 3 plans

Plans:
- [x] 07-01-PLAN.md — TimeWheel data structure, DispatchQueue, WheelConfig, metrics, and job skipped state (TDD)
- [x] 07-02-PLAN.md — Promoter DB-to-wheel pipeline, PromotionRepository, and ScheduleStateChecker (TDD)
- [x] 07-03-PLAN.md — WheelManager integration, materializer notification, partition lifecycle, and main.go wiring

### Phase 8: WebSocket Dispatch and Control Plane
**Goal**: Executors receive job dispatch hints over persistent WebSocket connections and operators control the system via push commands -- executors are stateless and never touch DB
**Depends on**: Phase 7 (time wheel as hint source)
**Requirements**: WSKT-01, WSKT-02, WSKT-03, WSKT-04, CTRL-01, CTRL-02, CTRL-03
**Success Criteria** (what must be TRUE):
  1. Executors establish authenticated persistent WebSocket connections to the scheduler and receive push-hint dispatch messages
  2. Scheduler pushes job hints to connected executors; executors report success/failure results back to scheduler via WebSocket (executors never access DB)
  3. When a WebSocket connection drops, the executor reconnects automatically and the scheduler reassigns jobs only after reconnection
  4. Operator can pause/resume schedules and drain executors (stop new work, complete in-flight) via control commands pushed over WebSocket
  5. All control plane commands carry command_id, version, and TTL for idempotent delivery
**Plans**: 3 plans

Plans:
- [x] 08-01-PLAN.md — WebSocket message protocol, auth, config, ExecutorHub, and ExecutorConn (TDD)
- [x] 08-02-PLAN.md — ExecutorClient with reconnect, hint handling, and result reporting (TDD)
- [x] 08-03-PLAN.md — Control plane (pause/resume/drain), Phase 8 metrics, and main.go integration

### Phase 9: DAG Runtime Resolution
**Goal**: Jobs with upstream dependencies are held until their dependencies resolve, enabling multi-step workflows with configurable gate logic
**Depends on**: Phase 8 (dispatcher completion hook for propagation)
**Requirements**: DAG-01, DAG-02, DAG-03, DAG-04
**Success Criteria** (what must be TRUE):
  1. A job with upstream dependencies enters `pending_deps` state and transitions to `queued` only when all upstreams succeed ("all" gate)
  2. "Any" resolution mode unblocks the downstream job when the first upstream completes successfully
  3. "Threshold" resolution mode unblocks the downstream job when N-of-M upstreams complete
  4. A job stuck in `pending_deps` beyond a configurable timeout transitions to `dep_failed` rather than blocking indefinitely
**Plans**: 3 plans

Plans:
- [x] 09-01-PLAN.md — Domain FSM (pending_deps/dep_failed), DB migration (job_dependencies table), JobDependencyRepository, DAGConfig (TDD)
- [x] 09-02-PLAN.md — DependencyResolver with all/any/threshold gate evaluation, failure cascading, CompletionHook wiring (TDD)
- [x] 09-03-PLAN.md — DepTimeoutSweep, force-resolve control extension, DAG metrics, main.go integration

### Phase 9.1: Integration & Metrics Polish
**Goal**: Fix integration gaps and tech debt in completed phases (6-9) before proceeding to new feature work — wire uncalled metrics, fix accounting bugs, enforce type safety, add correlation logging, and close shutdown race
**Depends on**: Phase 9 (all completed phases must be done)
**Requirements**: Hardens OBSV-03, DAG-01, DAG-04, WSKT-02, WSKT-04 (all already satisfied — this phase addresses integration warnings and tech debt)
**Gap Closure:** Closes integration issues from v1.1 milestone audit
**Success Criteria** (what must be TRUE):
  1. All registered Prometheus metrics have at least one call site recording values (PromotionLatency, HintsDispatched, HintsAcked, ExecutorReconnections, GracePeriodExpirations, ControlCommandsIssued, ForceResolve counters)
  2. PendingDepsGauge is incremented when a job enters `pending_deps` and decremented on resolution — gauge never goes negative
  3. `sweep.go` uses `domain.StatePendingDeps` and `domain.StateDepFailed` constants instead of string literals
  4. All Phase 7/8/9 hot-path log lines use `observability.WithCorrelation` instead of bare `slog`
  5. Drain goroutine has a done-channel and completes before `executorHub.Stop()` is called during shutdown
**Plans**: 3 plans

Plans:
- [x] 09.1-01-PLAN.md — Wire 9 unwired metrics, fix PendingDepsGauge accounting, replace string literals with domain constants, metric unit tests
- [x] 09.1-02-PLAN.md — Retrofit correlation logging on 6 hot-path files, CI grep check for bare slog regressions
- [x] 09.1-03-PLAN.md — Drain goroutine done-channel + DrainTimeout config, shutdown ordering integration test

### Phase 10: Backpressure
**Goal**: The system throttles job creation and dispatch under load, preventing queue explosion while maintaining tenant isolation
**Depends on**: Phase 7 (wheel dispatch rate), Phase 8 (WebSocket capacity reporting), Phase 9 (complete dispatch path)
**Requirements**: BKPR-01, BKPR-02, BKPR-03
**Success Criteria** (what must be TRUE):
  1. Materializer checks per-tenant queue depth before creating new jobs and suppresses materialization when the tenant exceeds its threshold
  2. Scheduler tracks executor capacity via WebSocket heartbeat acknowledgments and stops dispatching to full executors
  3. Backpressure uses hysteresis with dual thresholds (high-water activates, low-water deactivates) and a minimum hold time to prevent oscillation
**Plans**: TBD

Plans:
- [ ] 10-01: TBD
- [ ] 10-02: TBD

### Phase 11: History API
**Goal**: Operators and integrations can query job and run execution history for debugging, auditing, and monitoring
**Depends on**: Phase 9 (job states finalized including pending_deps/dep_failed)
**Requirements**: HIST-01, HIST-02
**Success Criteria** (what must be TRUE):
  1. API returns job history filtered by tenant, schedule, status, and time range with cursor-based pagination
  2. API returns run history for a specific job showing the full chain of attempts with outcomes
**Plans**: 2 plans

Plans:
- [ ] 11-01-PLAN.md — HistoryRepository with cursor-based pagination, dynamic filters, HistoryService with composite job detail, and unit tests (TDD)
- [ ] 11-02-PLAN.md — HistoryHandler HTTP layer, cursor pagination response helper, route registration, and main.go wiring

### Phase 12: Data Retention
**Goal**: The system automatically purges old data to prevent unbounded storage growth while preserving recent history and audit trails
**Depends on**: Phase 11 (history API validates retention does not corrupt historical views)
**Requirements**: RETN-01, RETN-02
**Success Criteria** (what must be TRUE):
  1. A background process deletes completed jobs and runs older than a configurable TTL (default 30 days) in batches without blocking active queries
  2. Dead-letter entries are retained for 90 days and audit log entries for 365 days, each with separately configurable TTLs
**Plans**: TBD

Plans:
- [ ] 12-01: TBD

### Phase 13: Backpressure & Metrics Wiring
**Goal**: Wire the fully-implemented backpressure subsystem into the production startup path and fix QueueDepth label mismatch — closing the last 4 audit gaps
**Depends on**: Phase 10 (backpressure components), Phase 6 (metrics)
**Requirements**: BKPR-01, BKPR-02, BKPR-03, OBSV-03
**Gap Closure:** Closes all gaps from v1.1 milestone audit
**Success Criteria** (what must be TRUE):
  1. `NewQueueDepthTracker()` and `NewBackpressureMonitor()` are instantiated in main.go and passed to `NewMaterializer()`
  2. Materializer's `ShouldSuppress` path is active in production (bpChecker is non-nil)
  3. Executor capacity data from HintAck messages reaches the BackpressureMonitor for suppression decisions
  4. WS result handler decrements `QueueDepth` with the correct tenant_id label (not empty string)
**Plans**: 2 plans

Plans:
- [ ] 13-01-PLAN.md — Hub tenant_id injection via jobTenants map, ResultMessage TenantID field, grace period cleanup, capacity-aware dispatch
- [ ] 13-02-PLAN.md — BP env var overrides (TICK_BP_ prefix), kill switch, component instantiation in main.go, wsResultHandler depthTracker wiring

## Progress

**Execution Order:**
Phases execute in numeric order: 6 -> 7 -> 8 -> 9 -> 9.1 -> 10 -> 11 -> 12 -> 13
(Decimal phases, if inserted, execute between their surrounding integers.)

| Phase | Milestone | Plans Complete | Status | Completed |
|-------|-----------|----------------|--------|-----------|
| 1. Schema and Domain Foundation | v1.0 | 3/3 | Complete | 2026-02-21 |
| 2. Partition Lease Infrastructure | v1.0 | 4/4 | Complete | 2026-02-21 |
| 3. Schedule Management API | v1.0 | 5/5 | Complete | 2026-02-22 |
| 3.1. Cross-Phase Integration Wiring | v1.0 | 2/2 | Complete | 2026-02-23 |
| 3.2. v1.0 Integration Polish | v1.0 | 1/1 | Complete | 2026-02-23 |
| 4. Occurrence Materialization | v1.0 | 3/3 | Complete | 2026-02-23 |
| 5. Job Execution | v1.0 | 5/5 | Complete | 2026-02-24 |
| 5.1. HandlerRef Persistence Fix | v1.0 | 1/1 | Complete | 2026-02-24 |
| 6. Observability Foundation | v1.1 | 2/2 | Complete | 2026-02-25 |
| 7. Two-Tier Time Wheel | v1.1 | 3/3 | Complete | 2026-02-25 |
| 8. WebSocket Dispatch and Control Plane | v1.1 | 3/3 | Complete | 2026-02-26 |
| 9. DAG Runtime Resolution | v1.1 | 3/3 | Complete | 2026-02-26 |
| 9.1. Integration & Metrics Polish | v1.1 | 3/3 | Complete | 2026-02-26 |
| 10. Backpressure | 2/2 | Complete    | 2026-02-26 | - |
| 11. History API | 2/2 | Complete    | 2026-02-26 | - |
| 12. Data Retention | 2/2 | Complete    | 2026-02-27 | - |
| 13. Backpressure & Metrics Wiring | 2/2 | Complete    | 2026-02-27 | - |
