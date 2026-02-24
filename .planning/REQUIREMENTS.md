# Requirements: Tick Engine

**Defined:** 2026-02-21
**Core Value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing

## v1 Requirements

Requirements for initial release. Each maps to roadmap phases.

### Scheduling

- [x] **SCHED-01**: User can create cron schedules with standard 5/6-field expressions
- [x] **SCHED-02**: User can create one-time delayed tasks at a specific future time
- [x] **SCHED-03**: User can create fixed-interval schedules (every N seconds/minutes/hours)
- [x] **SCHED-04**: Schedule evaluation respects configured timezone including DST transitions
- [x] **SCHED-05**: User can create, read, update, pause, resume, and delete schedules via API
- [x] **SCHED-06**: System applies configurable misfire policies (skip, fire_now, catch_up, next_only, clamp) with grace windows
- [x] **SCHED-07**: User can create schedules dynamically at runtime via API

### Execution

- [x] **EXEC-01**: System guarantees at-least-once delivery for all scheduled jobs
- [x] **EXEC-02**: Tasks execute across a pool of distributed workers
- [x] **EXEC-03**: Failed tasks retry with configurable backoff, max attempts, jitter, and retry window
- [x] **EXEC-04**: System enforces per-task timeout and marks stuck tasks as failed
- [ ] **EXEC-05**: Scheduler pushes best-effort hints via WebSocket; executors claim jobs from DB authoritatively
- [x] **EXEC-06**: Every job carries a framework-generated idempotency key for exactly-once effects
- [x] **EXEC-07**: Jobs exhausting all retries move to a dead-letter queue for inspection and replay
- [x] **EXEC-08**: Work is partitioned by hash(tenant_id, key); partitions owned via lease; adding nodes rebalances

### Dependencies

- [ ] **DEPS-01**: User can define DAG dependencies between jobs (Job A before Job B)
- [x] **DEPS-02**: System validates DAG at definition time and rejects cycles

### Multi-Tenancy

- [x] **TENT-01**: Each tenant's schedules, jobs, and runs are logically isolated
- [x] **TENT-02**: Per-tenant quotas limit schedules, concurrent jobs, and QPS
- [ ] **TENT-03**: Tenants have configurable priority levels affecting dispatch ordering
- [ ] **TENT-04**: Saturated tenants automatically switch to aggressive misfire policies without affecting others

### Observability

- [ ] **OBSV-01**: System exposes Prometheus metrics for due lag, queue depth, error rates, and lease churn
- [ ] **OBSV-02**: All logs include structured fields (tenant_id, schedule_id, job_id, run_id)
- [ ] **OBSV-03**: User can query job/run history via API with filtering by tenant, schedule, status, time range
- [x] **OBSV-04**: Immutable audit log records all schedule changes and manual interventions
- [ ] **OBSV-05**: Metrics track misfire counts by policy type and backpressure events per tenant

### Failure Handling

- [x] **FAIL-01**: Failed jobs automatically retry per their configured retry policy
- [x] **FAIL-02**: Workers hold time-limited leases; expired leases trigger reassignment
- [x] **FAIL-03**: System self-heals on node loss by redistributing partitions and reconciling work
- [x] **FAIL-04**: Every lease includes a monotonic fencing token validated on all state-mutating writes
- [x] **FAIL-05**: Each task defines its own failure policy: retry with backoff, fail-fast, or dead-letter
- [ ] **FAIL-06**: Partition rebalance rebuilds time wheel from DB and reconciles in-flight jobs

## v2 Requirements

Deferred to future release. Tracked but not in current roadmap.

### Dependencies

- **DEPS-03**: Multiple resolution modes (all/any/threshold) over upstream completions
- **DEPS-04**: Dependency timeouts that fail or unblock dependent jobs
- **DEPS-05**: Cross-schedule dependencies between different schedule definitions

### Observability

- **OBSV-06**: End-to-end distributed trace chain (schedule -> occurrence -> job -> run) via OpenTelemetry

### Failure Handling

- **FAIL-07**: Graceful drain command for zero-downtime maintenance

## Out of Scope

| Feature | Reason |
|---------|--------|
| Sub-second scheduling | 1-second tick resolution covers all use cases; sub-second requires fundamentally different architecture |
| Durable execution / replay | This is a scheduler, not Temporal. At-least-once with idempotency keys is the contract |
| Data passing between dependent jobs (XCom-style) | Pushes toward workflow engine; jobs communicate through external stores |
| Dynamic DAG modification at runtime | Static DAGs validated at creation are safer and sufficient |
| Container/pod-per-task execution | Embedded executors via WebSocket; container orchestration is a separate concern |
| Built-in dashboarding UI | Export to Prometheus/Grafana; operators use existing observability stack |
| Log aggregation/storage | Executors emit logs to their own infrastructure; scheduler is not a log aggregator |
| Tenant self-service admin UI | API is the interface; UI can be a separate project |
| Schema-per-tenant isolation | Logical isolation via tenant_id column is sufficient and simpler |
| Calendar-based scheduling (business days, holidays) | Can be layered later via custom trigger types |
| Circuit breaker at scheduler level | Better implemented at executor or service mesh level |
| Automatic rollback/compensation (saga) | Application-specific logic; not a scheduler concern |
| Redis cache tier | Two-tier (memory + DB) is sufficient |
| gRPC transport | WebSocket chosen for executor connections |

## Traceability

Which phases cover which requirements. Updated during roadmap creation.

| Requirement | Phase | Status |
|-------------|-------|--------|
| SCHED-01 | Phase 3 | Complete |
| SCHED-02 | Phase 3 | Complete |
| SCHED-03 | Phase 3 | Complete |
| SCHED-04 | Phase 4 | Complete |
| SCHED-05 | Phase 3 | Complete |
| SCHED-06 | Phase 4 | Complete |
| SCHED-07 | Phase 3 | Complete |
| EXEC-01 | Phase 5 | Complete |
| EXEC-02 | Phase 5 | Complete |
| EXEC-03 | Phase 5 | Complete |
| EXEC-04 | Phase 5 | Complete |
| EXEC-05 | Phase 7 | Pending |
| EXEC-06 | Phase 4 | Complete |
| EXEC-07 | Phase 5 (+5.1 fix) | Complete |
| EXEC-08 | Phase 2 (+3.1 wiring, +3.2 polish) | Complete |
| DEPS-01 | Phase 8 | Pending |
| DEPS-02 | Phase 3 | Complete |
| TENT-01 | Phase 3 | Complete |
| TENT-02 | Phase 3 | Complete |
| TENT-03 | Phase 7 | Pending |
| TENT-04 | Phase 7 | Pending |
| OBSV-01 | Phase 9 | Pending |
| OBSV-02 | Phase 9 | Pending |
| OBSV-03 | Phase 9 | Pending |
| OBSV-04 | Phase 3 | Complete |
| OBSV-05 | Phase 9 | Pending |
| FAIL-01 | Phase 5 (+5.1 fix) | Complete |
| FAIL-02 | Phase 2 (+3.1 wiring) | Complete |
| FAIL-03 | Phase 5 (+5.1 fix) | Complete |
| FAIL-04 | Phase 2 | Complete |
| FAIL-05 | Phase 5 | Complete |
| FAIL-06 | Phase 6 | Pending |

**Coverage:**
- v1 requirements: 32 total
- Mapped to phases: 32
- Unmapped: 0

---
*Requirements defined: 2026-02-21*
*Last updated: 2026-02-24 after Phase 5.1 gap closure phase creation*
