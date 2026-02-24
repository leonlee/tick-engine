# Architecture

**Analysis Date:** 2026-02-21

## Pattern Overview

**Overall:** Distributed scheduling system with separated control plane and data plane, using lease-based partitioning and a multi-tier time-wheel indexing strategy for high-throughput job dispatch (target: 1000 QPS per node).

**Key Characteristics:**
- Control plane / data plane separation for independent scaling
- Lease-based partition ownership with fencing tokens to prevent split-brain
- Multi-tier indexing (DB buckets + memory time wheel) for O(1) enqueue/dequeue
- At-least-once delivery with exactly-once-effects via idempotency keys
- DAG-based dependency resolution with multiple dependency modes (all/any/threshold)
- Tenant isolation with per-tenant quotas and resource policies

## Layers

**Control Plane (Manager):**
- Purpose: Schedule CRUD operations, definition versioning, dependency DAG validation, quota enforcement, policy management
- Location: `Manager` service (to be implemented in `/services/manager` or `/cmd/manager`)
- Contains: API handlers, definition store access, DAG validator, quota enforcer
- Depends on: Durable store (schedules, definitions, policies, audit logs)
- Used by: External clients, scheduler workers for definition lookups

**Data Plane (Scheduler Workers):**
- Purpose: Materialize occurrences into jobs, apply misfire policies, manage partition leases, handle job dispatch coordination
- Location: `Scheduler` service (to be implemented in `/services/scheduler` or `/cmd/scheduler`)
- Contains: Occurrence materialization loop, time-wheel management, lease renewal, partition coordination
- Depends on: Durable store, partition leases, schedule definitions from control plane
- Used by: Executors for job availability signals, dependency resolver for completion events

**Execution Layer (Executors):**
- Purpose: Execute jobs, report run results, enforce idempotency, apply retry policies
- Location: Distributed in application services or `Executor` service (to be implemented in `/services/executor` or `/cmd/executor`)
- Contains: Job lease acquisition, handler invocation, result reporting, error handling
- Depends on: Job store, idempotency enforcement, retry policy enforcement
- Used by: Job completion drives dependency resolution

**Dependency Resolver:**
- Purpose: Track job completion events, update dependency states, release dependent jobs
- Location: Can be standalone service or co-located with scheduler (to be implemented in `/services/resolver` or as part of scheduler)
- Contains: Dependency state machine, timeout enforcement, release logic
- Depends on: Job completion events, dependency state store
- Used by: Job dispatch logic to gate job execution

**Persistence Layer (Durable Store):**
- Purpose: Single source of truth for all schedule state, job tracking, and audit
- Location: Database configuration (to be implemented in `/db` or `/storage`)
- Contains: All schema tables (tenants, schedule_definitions, schedule_states, occurrences, jobs, runs, dependencies, dependency_states, leases, retry_policies, dead_letters, audit_logs)
- Depends on: None (foundation)
- Used by: All other layers

## Data Flow

**Schedule Creation and Materialization:**

1. Client calls `CreateSchedule` on Manager API
2. Manager validates definition, checks quotas, stores schedule_definition and schedule_state
3. Manager emits change event to audit log
4. Scheduler worker reads due schedules from `schedule_states` (indexed by `next_fire_time`)
5. Scheduler acquires partition lease for schedule
6. Scheduler computes occurrences deterministically from schedule definition
7. Scheduler applies misfire policy if schedule is overdue
8. Scheduler inserts occurrences with dedupe key (`schedule_id`, `scheduled_time`)
9. Scheduler materializes jobs from occurrences in batches
10. Jobs created in `queued` state with idempotency key and payload

**Job Dispatch and Execution:**

1. Executor requests jobs with `LeaseJobs(partition_key, limit)` from scheduler's job queue
2. Job must pass dependency state check: if dependencies not all ready, execution is blocked
3. Dependency Resolver updates `dependency_state` when upstream jobs complete
4. Once all dependencies are `ready`, job becomes eligible for lease
5. Executor leases job (exclusive ownership via DB lease with TTL)
6. Executor invokes handler with payload and idempotency key
7. Executor creates `Run` record with state=`started`
8. On completion, executor updates `Run` with result_code and state
9. If successful: job state → `succeeded`, trigger dependency resolution
10. If failed: increment retry attempt, compute `retry_at`, state → `queued` for retry
11. After max retries exhausted: job state → `deadletter`

**Occurrence and Time-Wheel Promotion:**

1. DB stores occurrences in time buckets (minute/hour/day granularity)
2. Scheduler promotion loop periodically loads upcoming buckets into memory
3. Memory time wheel holds tasks due in next N minutes/hours per partition
4. Dedupe key prevents duplicate occurrences across promotion cycles
5. On tick/dequeue: occurrence is verified against DB (idempotent check)
6. Occurrence materialized to job only once via dedupe

**State Management:**

- Schedule state mutations: versioned with optimistic locking on `schedule_definitions`
- Job state transitions: compare-and-swap on `state` + `lease_id` to prevent concurrent updates
- Occurrence state: `due` → `materialized` or `skipped` (atomic within transaction)
- Dependency state: `pending` → `ready` or `blocked` or `failed` (driven by completion events)
- Lease state: held by `holder` with `expires_at`, can be stolen on expiration

## Key Abstractions

**Occurrence:**
- Purpose: Represents a single scheduled time slot from a schedule definition
- Examples: One fire time for a cron schedule, or the single execution time for a one-time schedule
- Pattern: Idempotently created from schedule definition; dedupe prevents duplicates across restarts; bridges schedule intent to job reality

**Job:**
- Purpose: Concrete executable unit materialized from an occurrence, with resolved payload and execution context
- Examples: `src/models/job.ts` (to be created) will define job fields and state transitions
- Pattern: Created only after dependencies are resolved; carries idempotency key to guarantee exactly-once effects; retried per policy until success or deadletter

**Lease:**
- Purpose: Ownership token that grants exclusive access to a resource (partition or job)
- Examples: Partition lease held by scheduler worker; job lease held by executor
- Pattern: Short TTL (seconds) with renewal heartbeat; expiration allows recovery; fencing token prevents split-brain

**Partition:**
- Purpose: Sharding unit for horizontal scaling; ownership via lease
- Examples: `hash(tenant_id, schedule_id)` or `hash(tenant_id, partition_key)`
- Pattern: Each partition has one owner (scheduler worker or executor group); own their occurrence indices and job leases

**Dependency State:**
- Purpose: Tracks whether prerequisites for a job are satisfied
- Examples: Job B waits for Job A (`all` mode); Job C waits for either Job A or Job B (`any` mode)
- Pattern: Updated when upstream jobs complete; blocks job dispatch until all prerequisites met; can timeout and fail dependent

**Misfire Policy:**
- Purpose: Defines behavior for schedules that fire late due to outage, backlog, or pause
- Examples: `skip` (drop missed), `fire_now` (one execution ASAP), `catch_up` (all missed, up to cap), `next_only` (skip past), `clamp` (treat as now)
- Pattern: Applied during occurrence materialization; gates how many jobs created for overdue schedules; adjusted dynamically under backpressure

## Entry Points

**Manager API:**
- Location: `src/api/manager.ts` or `cmd/manager/server.ts` (to be created)
- Triggers: Client HTTP/gRPC requests
- Responsibilities: Schedule CRUD, definition validation, dependency DAG checks, quota checks, audit logging

**Scheduler Loop:**
- Location: `src/scheduler/loop.ts` or `cmd/scheduler/loop.ts` (to be created)
- Triggers: Periodic timer (configurable scan interval)
- Responsibilities: Scan due schedules, acquire partition leases, materialize occurrences, apply misfire policies, enqueue jobs

**Executor Lease/Pull Loop:**
- Location: Executor service (in application services)
- Triggers: Heartbeat timer, push hints from scheduler
- Responsibilities: Request job leases, check dependency states, invoke handlers, report results

**Dependency Resolver:**
- Location: `src/resolver/loop.ts` or as part of scheduler (to be created)
- Triggers: Job completion events, timeout checks
- Responsibilities: Update dependency states, release dependent jobs

## Error Handling

**Strategy:** Layered approach with graceful degradation and safe retry semantics

**Patterns:**
- Transient failures (network, temporary DB issues): Exponential backoff via `RetryPolicy`; lease renewal prevents ownership loss
- Handler errors (application logic fails): Captured in `Run` record; retry up to `max_attempts`; exhausted retries moved to dead-letter queue
- Scheduler errors (lease lost, partition conflict): Lease expiration triggers re-election; new owner reconciles due windows
- Dependency timeout: Failed or unblocked based on policy; upstream job failure cascades to dependents
- Misfire under saturation: Switch to `skip` or `next_only` per-schedule to prevent queue explosion; applies backpressure feedback

## Cross-Cutting Concerns

**Logging:** Application logs execution flow at key transitions (schedule created, job queued, run started, completion). Structured logging with context (tenant_id, job_id, run_id, schedule_id).

**Validation:** Manager API validates schedule definitions at creation/update (cron syntax, timezone, handler existence). Dependency DAG validated for cycles. Idempotency keys enforced unique per job.

**Authentication:** All APIs require tenant context (tenant_id) passed from client or derived from auth token. Control plane gates mutation operations; data plane operates within authenticated tenant scope.

**Observability:** Metrics track due lag (delay from scheduled_time to actual run), queue depth, lease churn, retry rates, misfire counts. Audit log immutably records schedule definition changes and manual interventions. Trace IDs propagated through schedule → occurrence → job → run chain.

---

*Architecture analysis: 2026-02-21*
