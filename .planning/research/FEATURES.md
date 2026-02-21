# Feature Research: Distributed Scheduling Systems

**Research Date:** 2026-02-21
**Dimension:** Features
**Systems Studied:** Quartz (Java), Temporal (Go/multi-lang), Apache Airflow (Python), db-scheduler (Java), Celery Beat (Python)
**Focus Areas:** Scheduling primitives, execution models, dependency handling, multi-tenancy, observability, failure handling

---

## Landscape Summary

Distributed scheduling systems span a wide spectrum from lightweight DB-polled schedulers (db-scheduler) through enterprise job schedulers (Quartz) to full workflow orchestration engines (Temporal, Airflow). The feature set a system offers determines where it sits on this spectrum. Tick Engine targets the middle ground: a scheduling-focused system with dependency support, multi-tenancy, and high-throughput dispatch -- more capable than db-scheduler or Quartz, but deliberately not a workflow orchestration engine like Temporal or Airflow.

---

## Feature Comparison Matrix

| Feature | Quartz | Temporal | Airflow | db-scheduler | Celery Beat | Tick Engine (planned) |
|---|---|---|---|---|---|---|
| **Cron scheduling** | Yes | Yes (schedules) | Yes (DAG scheduling) | Yes | Yes | Yes |
| **One-time scheduling** | Yes (SimpleTrigger) | Yes (StartWorkflow) | Limited (manual trigger) | Yes (one-time tasks) | No | Yes |
| **Interval scheduling** | Yes (SimpleTrigger) | Yes | Yes (timedelta) | Yes (FixedDelay) | Yes | Yes |
| **Timezone support** | Yes | Yes | Yes | No | Yes (celery-redbeat) | Yes |
| **Misfire policies** | Yes (3 policies) | N/A (durable) | Yes (catchup flag) | Limited (dead execution) | No | Yes (5 policies) |
| **DAG dependencies** | No | Yes (child workflows) | Yes (core feature) | No | No | Yes |
| **Multi-tenancy** | No (single-app) | Yes (namespaces) | Limited (multi-tenant DAGs) | No | No | Yes (core) |
| **Horizontal scaling** | Clustered (DB-lock) | Yes (native) | Yes (CeleryExecutor) | Yes (DB polling) | No (single-beat) | Yes (partition-based) |
| **Dead-letter queue** | No | No (retries infinite) | No (task marked failed) | No | No | Yes |
| **Audit logging** | No | Yes (event history) | Yes (task instance logs) | No | No | Yes |
| **Retry with backoff** | Misfire-based | Yes (native, configurable) | Yes (retries param) | Limited | Yes (Celery retries) | Yes |
| **Idempotency keys** | No | Yes (workflow ID) | No (task instance key) | No | No | Yes |
| **Backpressure** | No | Yes (task queue backpressure) | Yes (pool limits) | Implicit (poll rate) | No | Yes (quota-based) |
| **WebSocket transport** | No (RMI/JMX) | No (gRPC) | No (Celery/K8s) | No (DB only) | No (Redis/RabbitMQ) | Yes |

---

## 1. Scheduling Primitives

### Table Stakes

#### F-SP-1: Cron Expressions
**What:** Standard cron-syntax scheduling (5 or 6 field) with timezone awareness.
**Who has it:** All five systems support cron or cron-like scheduling.
**Complexity:** Low. Well-understood parsing libraries exist for every language (robfig/cron for Go).
**Dependencies:** Timezone database (IANA tzdata).
**Why table stakes:** Users will not adopt a scheduler that cannot express "run at 2am every Monday." This is the most basic expectation.

#### F-SP-2: One-Time (Delayed) Tasks
**What:** Schedule a task to run once at a specific future time.
**Who has it:** Quartz (SimpleTrigger), Temporal (StartWorkflow with delay), db-scheduler (one-time tasks). Airflow and Celery Beat have limited/no support.
**Complexity:** Low. Simpler than recurring schedules -- just store and fire.
**Dependencies:** None beyond core scheduler loop.
**Why table stakes:** Dynamic one-time tasks (e.g., "cancel order if not paid in 30 minutes") are explicitly in Tick Engine's target use cases.

#### F-SP-3: Fixed Interval Scheduling
**What:** Run a task every N seconds/minutes/hours, independent of wall clock.
**Who has it:** All five systems in some form. db-scheduler has FixedDelay (runs N after last completion) and Recurring (fixed rate). Quartz has SimpleTrigger with repeat interval.
**Complexity:** Low. Simpler than cron since no calendar math required.
**Dependencies:** None beyond core scheduler loop.
**Why table stakes:** Common pattern for polling, cleanup, and heartbeat-style tasks.

#### F-SP-4: Timezone Support
**What:** Schedule evaluation respects the configured timezone, including DST transitions.
**Who has it:** Quartz, Temporal, Airflow, Celery Beat. db-scheduler does NOT support timezones natively.
**Complexity:** Medium. DST transitions create edge cases (2am fires twice or not at all). Requires IANA timezone database and careful handling of ambiguous/skipped times.
**Dependencies:** IANA tzdata, cron expression evaluator.
**Why table stakes:** Any production scheduler serving global tenants needs timezone support. Without it, users must compute UTC offsets themselves and handle DST manually.

#### F-SP-5: Schedule Lifecycle Management (CRUD + Pause/Resume)
**What:** Create, read, update, delete schedules. Pause and resume without deleting.
**Who has it:** All five systems in some form. Quartz has full lifecycle. Airflow has DAG pause. Temporal has schedule pause. db-scheduler supports it via API.
**Complexity:** Low-Medium. Pause/resume requires careful handling of in-flight jobs and next-fire-time computation.
**Dependencies:** Version control on definitions, state machine for schedule status.
**Why table stakes:** Basic operational requirement. Operators need to stop a schedule during an incident without destroying its definition.

### Differentiators

#### F-SP-6: Misfire Policies (Multiple Strategies)
**What:** Configurable behavior when a scheduled time is missed (node outage, backlog, pause). Strategies: skip, fire_now, catch_up, next_only, clamp.
**Who has it:** Quartz has 3 misfire policies (smart, fire-now, do-nothing). Airflow has a boolean `catchup` flag. Temporal does not need this (durable execution model means nothing is "missed"). db-scheduler has dead-execution detection but no configurable policy. Celery Beat has no misfire handling.
**Complexity:** Medium-High. Five policies, each with edge cases. Must interact correctly with backpressure, grace windows, and the promotion loop.
**Dependencies:** F-SP-1/2/3 (schedule types), grace window config, backpressure integration.
**Why differentiating:** Quartz's misfire handling is notoriously confusing (different behavior per trigger type). Offering clear, per-schedule configurable policies with a grace window is a meaningful improvement.

#### F-SP-7: Dynamic Schedule Creation at Runtime
**What:** Create schedules via API at runtime (not just static configuration).
**Who has it:** Quartz (full API), Temporal (schedule API), db-scheduler (programmatic). Airflow is primarily file-based DAG definitions (dynamic DAGs are possible but second-class). Celery Beat requires config or database backend.
**Complexity:** Low. API-driven is the natural model for Tick Engine.
**Dependencies:** Manager API, validation layer, quota enforcement.
**Why differentiating:** Airflow's file-based model makes dynamic scheduling awkward. Being fully API-driven from day one is an advantage for embedding in other services.

### Anti-Features

#### F-SP-X1: Sub-Second Scheduling
**What:** Tick precision below 1 second (millisecond-level scheduling).
**Who has it:** Temporal (workflow timers can be sub-second). Not typical for job schedulers.
**Why NOT build:** Massively increases complexity of the time wheel, tick loop, and clock synchronization. 1-second granularity covers all stated use cases. Sub-second scheduling pushes into real-time territory that requires fundamentally different architecture.

#### F-SP-X2: Calendar-Based Scheduling (Business Days, Holidays)
**What:** Schedule expressions that understand business calendars, holidays, fiscal quarters.
**Who has it:** Quartz (Calendar exclusions). Airflow has some timetable plugins.
**Why NOT build (v1):** Significant complexity to model arbitrary calendars. Can be layered on later via custom trigger types or external calendar resolution. Focus v1 on cron/interval/one-time.

---

## 2. Execution Models

### Table Stakes

#### F-EM-1: At-Least-Once Delivery
**What:** Every scheduled task fires at least once, even under node failures.
**Who has it:** All five systems guarantee this (or aim to). It is the baseline correctness contract.
**Complexity:** Medium. Requires durable storage, lease-based ownership, and failure detection.
**Dependencies:** Durable store, lease mechanism, failure detection (heartbeat/TTL).
**Why table stakes:** Without at-least-once, the scheduler is unreliable. This is the minimum viable correctness guarantee.

#### F-EM-2: Distributed Execution (Multiple Workers)
**What:** Tasks can be executed by any available worker in a pool.
**Who has it:** All five systems. Quartz clusters share a DB. Temporal has worker pools. Airflow has CeleryExecutor/KubernetesExecutor. db-scheduler uses competing consumers. Celery Beat dispatches to Celery workers.
**Complexity:** Medium. Requires work distribution, load balancing, and coordination.
**Dependencies:** Lease/claim mechanism, worker registry.
**Why table stakes:** A single-node scheduler is not distributed. Multiple workers executing tasks is the entire point.

#### F-EM-3: Configurable Retry with Backoff
**What:** Failed tasks retry with configurable max attempts, backoff strategy (exponential, linear), jitter, and retry window.
**Who has it:** Temporal (native, highly configurable). Airflow (retries + retry_delay). Celery (retry with countdown/max_retries). Quartz (misfire-based, not true retry). db-scheduler (limited).
**Complexity:** Medium. State machine for job retry lifecycle. Must handle lease expiry, backoff computation, and max-attempts cutoff.
**Dependencies:** Job state machine, retry policy configuration.
**Why table stakes:** Transient failures are common in distributed systems. Without configurable retry, every task handler must implement its own retry logic.

#### F-EM-4: Task Timeout Enforcement
**What:** Kill or mark failed a task that exceeds its configured timeout.
**Who has it:** Temporal (activity/workflow timeouts), Airflow (execution_timeout), Celery (time_limit/soft_time_limit). Quartz and db-scheduler have limited timeout support.
**Complexity:** Medium. Requires either active timeout monitoring (lease expiry) or periodic stuck-job detection.
**Dependencies:** Lease TTL mechanism, heartbeat from executors.
**Why table stakes:** Without timeouts, a stuck task blocks its slot forever. Unacceptable in production.

### Differentiators

#### F-EM-5: Push-Hint / Pull-Claim Dispatch Pattern
**What:** Scheduler sends best-effort hints over persistent connections (WebSocket); executor claims and leases from DB authoritatively. Hints reduce latency; DB pull ensures correctness.
**Who has it:** None of the compared systems use this exact pattern. Temporal uses gRPC long-polling. Airflow uses Celery message broker or K8s pods. db-scheduler uses DB polling. Quartz uses DB row locking.
**Complexity:** High. Requires WebSocket connection management, hint routing, reconnection handling, and fallback to pure polling.
**Dependencies:** WebSocket infrastructure, partition-aware routing, executor connection registry.
**Why differentiating:** Combines the low-latency of push-based dispatch with the correctness of pull-based claiming. Pure polling (db-scheduler, Quartz) has inherent latency; pure push (message brokers) has delivery guarantee challenges.

#### F-EM-6: Idempotent Execution Keys
**What:** Every job carries an idempotency key that handlers use to guarantee exactly-once effects, even under at-least-once delivery.
**Who has it:** Temporal (workflow ID as dedup key). Others do not provide this natively -- it is left to the application.
**Complexity:** Medium. Key generation from schedule + occurrence + template. Unique constraint enforcement in DB.
**Dependencies:** Dedupe key generation, unique DB constraints.
**Why differentiating:** Most schedulers punt idempotency to the application. Providing framework-level idempotency keys significantly reduces handler complexity and the risk of double-execution bugs.

#### F-EM-7: Dead-Letter Queue
**What:** Jobs that exhaust all retries are moved to a dead-letter store for inspection, manual replay, or archival rather than being silently dropped.
**Who has it:** None of the five systems have a first-class DLQ for scheduled jobs. Temporal keeps failed workflows in history. Airflow marks task instances as failed. Celery has a DLQ concept at the broker level but not at the scheduler level.
**Complexity:** Medium. Separate table/store, metadata capture (final error, attempts, payload), UI/API for inspection and replay.
**Dependencies:** F-EM-3 (retry exhaustion), storage, replay mechanism.
**Why differentiating:** Operationally critical. When something fails permanently, operators need to see it, understand why, and replay it. Providing this at the scheduler level rather than relying on broker-level or ad-hoc solutions is a real advantage.

#### F-EM-8: Partition-Based Horizontal Scaling
**What:** Work is partitioned by hash(tenant_id, schedule_id/partition_key). Each partition is owned by one scheduler via lease. Adding nodes rebalances partitions.
**Who has it:** Temporal (shard-based internally). Airflow scales executors but the scheduler itself was single-process until Airflow 2.x (now HA with multiple schedulers). Quartz uses DB row locking (not partition-based). db-scheduler uses competing consumers (no partitions).
**Complexity:** High. Partition assignment, lease management, rebalance protocol, wheel rebuild on ownership change.
**Dependencies:** Lease infrastructure, consistent hashing or partition table, rebalance reconciliation.
**Why differentiating:** True partitioned ownership is cleaner than DB-lock contention (Quartz) or competing-consumer polling (db-scheduler). It enables per-partition time wheels and predictable ownership.

### Anti-Features

#### F-EM-X1: Durable Execution / Replay-Based Recovery
**What:** Record every step of task execution and replay from checkpoint on failure (Temporal's core model).
**Who has it:** Temporal (event sourcing + deterministic replay).
**Why NOT build:** This is an entire execution runtime, not a scheduler. It fundamentally changes the programming model (deterministic workflows). Tick Engine is a scheduler with at-least-once delivery, not a workflow engine. Explicitly out of scope per PROJECT.md.

#### F-EM-X2: Container/Pod-Per-Task Execution
**What:** Spin up an isolated container or Kubernetes pod for each task execution.
**Who has it:** Airflow (KubernetesExecutor), some Temporal deployments.
**Why NOT build:** Tick Engine uses embedded executors connected via WebSocket. Container orchestration is a separate concern. Adding K8s integration would introduce massive operational complexity and couple the scheduler to a specific infrastructure platform.

---

## 3. Dependency Handling

### Table Stakes

#### F-DH-1: Basic DAG Dependencies (Job A before Job B)
**What:** Define that one job must complete before another can start. Cycle detection at definition time.
**Who has it:** Airflow (core feature -- DAGs are the entire abstraction). Temporal (child/signal workflows). Quartz and db-scheduler have NO dependency support. Celery has chains/chords but these are task-graph primitives, not scheduler-level dependencies.
**Complexity:** Medium-High. DAG validation, dependency state tracking, completion event propagation, topological ordering.
**Dependencies:** Dependency state machine, job completion events, cycle detection algorithm.
**Why table stakes (for Tick Engine's positioning):** Since Tick Engine explicitly targets DAG-style dependencies as a core feature, this is table stakes for its own positioning. Note: for a pure job scheduler (db-scheduler, Quartz), dependencies are NOT table stakes.

### Differentiators

#### F-DH-2: Multiple Resolution Modes (All/Any/Threshold)
**What:** Dependencies resolve via different policies: `all` (every upstream must complete), `any` (first upstream to complete unblocks), `threshold` (N of M upstreams must complete).
**Who has it:** Airflow has `trigger_rule` with similar semantics (all_success, one_success, all_done, etc.). Temporal has similar patterns via signal/child workflows but not as declarative. No other system offers threshold-based resolution.
**Complexity:** High. Each mode has different state tracking. Threshold requires counting completed upstreams. Must handle upstream failures correctly per mode.
**Dependencies:** F-DH-1 (basic dependencies), dependency state machine.
**Why differentiating:** `any` and `threshold` modes enable fan-out/fan-in patterns and resilient pipelines where partial upstream completion is sufficient. Airflow has trigger_rules but they are DAG-run scoped, not cross-schedule.

#### F-DH-3: Dependency Timeouts
**What:** If a dependency is not resolved within a configured timeout, the dependent job either fails or is forcibly unblocked.
**Who has it:** Airflow has `execution_timeout` but not dependency-specific timeouts. Temporal has workflow/activity timeouts that can serve this purpose. No other system has explicit dependency timeouts.
**Complexity:** Medium. Timeout monitoring loop, policy decision (fail vs. force-unblock), integration with dependency state machine.
**Dependencies:** F-DH-1, timeout monitoring infrastructure.
**Why differentiating:** Without dependency timeouts, a failed upstream can silently block downstream jobs forever. This is a common production issue with Airflow DAGs that requires manual intervention.

#### F-DH-4: Cross-Schedule Dependencies
**What:** Dependencies between jobs from different schedule definitions, not just within a single DAG run.
**Who has it:** Airflow has `ExternalTaskSensor` (polling-based, fragile). Temporal can model this via signals between workflows. No other system supports this.
**Complexity:** High. Cross-schedule dependencies complicate the data model (dependency references can be schedule-level or job-level), require cross-partition coordination, and make cycle detection harder.
**Dependencies:** F-DH-1, cross-partition event propagation.
**Why differentiating:** Airflow's ExternalTaskSensor is widely acknowledged as a pain point (polling-based, timing-sensitive, fragile). A first-class cross-schedule dependency model is a meaningful improvement.

### Anti-Features

#### F-DH-X1: Dynamic DAG Modification at Runtime
**What:** Add or remove dependency edges while a DAG is executing.
**Who has it:** Temporal (dynamic child workflows). Not Airflow (DAG structure is fixed per run).
**Why NOT build:** Extremely complex to reason about correctness when the graph changes mid-execution. Static DAG definitions (validated at creation time) are safer and sufficient for Tick Engine's use cases. Dynamic modifications can be achieved by creating new schedule versions.

#### F-DH-X2: Data Passing Between Dependent Jobs
**What:** Output of Job A is automatically available as input to Job B via the scheduler.
**Who has it:** Airflow (XCom). Temporal (workflow return values).
**Why NOT build:** This pushes the scheduler toward being a data pipeline / workflow engine. Jobs should communicate through external stores or include sufficient context in their payloads. XCom is one of Airflow's most criticized features (hidden coupling, data size limits, serialization issues).

---

## 4. Multi-Tenancy

### Table Stakes

#### F-MT-1: Tenant Isolation (Data Separation)
**What:** Each tenant's schedules, jobs, and runs are logically isolated. One tenant cannot see or affect another tenant's data.
**Who has it:** Temporal (namespaces provide full isolation). Airflow has limited multi-tenancy (typically separate Airflow instances per team). Quartz, db-scheduler, and Celery Beat have no multi-tenancy.
**Complexity:** Medium. Tenant ID on every table, enforced in every query. Must be pervasive -- a single query missing the tenant filter is a data leak.
**Dependencies:** Tenant model in schema, tenant context propagation in all API paths.
**Why table stakes (for Tick Engine):** Multi-tenancy is a stated core design goal. Without data isolation, the system is unusable as a shared service.

#### F-MT-2: Per-Tenant Quotas
**What:** Limit the number of schedules, concurrent jobs, or QPS per tenant.
**Who has it:** Temporal (namespace-level rate limits and concurrency limits). Others do not have tenant-level quotas (single-tenant systems).
**Complexity:** Medium. Quota definition, enforcement at creation time and at dispatch time, quota tracking (may need counters or periodic aggregation).
**Dependencies:** F-MT-1 (tenant model), resource policy model.
**Why table stakes (for Tick Engine):** Without quotas, one tenant can starve all others. This is a fundamental requirement for any multi-tenant system.

### Differentiators

#### F-MT-3: Per-Tenant Priority and Scheduling Policies
**What:** Tenants can have different priority levels that affect job dispatch ordering. Higher-priority tenants get their jobs dispatched first under contention.
**Who has it:** Temporal has task queue priority (but not tenant-level). Airflow has pool-based resource allocation. No scheduler has true per-tenant priority.
**Complexity:** Medium-High. Priority-aware dispatch ordering, fair-share scheduling to prevent starvation of low-priority tenants.
**Dependencies:** F-MT-1, F-MT-2, dispatch queue ordering.
**Why differentiating:** Enables SLA differentiation between tenants in a shared platform. Not offered by any compared system at the tenant level.

#### F-MT-4: Tenant-Level Backpressure and Saturation Override
**What:** When a tenant's queue is saturated, automatically switch to more aggressive misfire policies (skip/next_only) to prevent queue explosion, without affecting other tenants.
**Who has it:** No compared system has per-tenant backpressure at the scheduler level.
**Complexity:** High. Requires real-time queue depth monitoring per tenant, threshold configuration, and dynamic misfire policy override.
**Dependencies:** F-MT-2 (quotas), F-SP-6 (misfire policies), queue depth metrics.
**Why differentiating:** Prevents noisy-neighbor cascading failures. A tenant that falls behind on processing should degrade gracefully rather than overwhelming the system.

### Anti-Features

#### F-MT-X1: Tenant-Level Schema Isolation (Separate Databases/Schemas)
**What:** Each tenant gets its own database schema or database instance.
**Who has it:** Some enterprise Airflow deployments use separate instances per team.
**Why NOT build:** Massively increases operational complexity (schema migrations per tenant, connection pool management, cross-tenant queries for admin). Logical isolation via tenant_id column is sufficient and much simpler.

#### F-MT-X2: Tenant Self-Service Administration UI
**What:** Web UI where tenants manage their own schedules, view job history, etc.
**Who has it:** Airflow (web UI), Temporal (web UI).
**Why NOT build (v1):** Tick Engine is infrastructure, not user-facing. The API is the interface. A UI can be built later by consumers or as a separate project. Building UI in v1 would distract from core engine correctness.

---

## 5. Observability

### Table Stakes

#### F-OB-1: Core Metrics (Due Lag, Queue Depth, Error Rates)
**What:** Expose metrics for: time between scheduled_time and actual execution (due lag), number of jobs in each state, retry/failure rates, lease churn.
**Who has it:** Temporal (comprehensive SDK and server metrics). Airflow (Statsd/Prometheus metrics for task duration, pool usage, scheduler heartbeat). Quartz has limited JMX metrics. db-scheduler has basic metrics. Celery has Flower monitoring.
**Complexity:** Low-Medium. Instrument key paths, export via Prometheus-compatible endpoint.
**Dependencies:** Metrics library (e.g., prometheus/client_golang), instrumentation points in scheduler and executor.
**Why table stakes:** Without metrics, operators cannot tell if the scheduler is healthy, falling behind, or failing silently. Due lag is the single most important metric for a scheduler.

#### F-OB-2: Structured Logging
**What:** Logs include structured fields (tenant_id, schedule_id, job_id, run_id) for correlation and filtering.
**Who has it:** All modern systems do this to varying degrees. Temporal has excellent structured logging. Airflow's logging is file-based per task.
**Complexity:** Low. Use a structured logging library (zerolog, zap for Go) and ensure context propagation.
**Dependencies:** Context propagation through all code paths.
**Why table stakes:** Without structured logs, debugging production issues requires grepping through unstructured text. Unacceptable for a distributed system.

#### F-OB-3: Job/Run History Queryable via API
**What:** API to query past job executions, their status, duration, errors, and retry history.
**Who has it:** Temporal (full workflow history). Airflow (task instance history). Quartz (limited). db-scheduler (limited). Celery (via result backend).
**Complexity:** Low-Medium. Query API over jobs and runs tables with filtering by tenant, schedule, status, time range.
**Dependencies:** Data retention policy (how long to keep history).
**Why table stakes:** Operators must be able to answer "did this schedule run successfully yesterday?" without access to application logs.

### Differentiators

#### F-OB-4: End-to-End Trace Chain (Schedule -> Occurrence -> Job -> Run)
**What:** Distributed trace that follows a schedule firing through occurrence materialization, job creation, dispatch, and execution with a single trace/span ID.
**Who has it:** Temporal (workflow execution history provides this implicitly). Airflow has limited tracing (task instance logs, not distributed traces). No other system provides end-to-end distributed tracing.
**Complexity:** Medium-High. Requires OpenTelemetry integration, span propagation across service boundaries (manager -> scheduler -> executor), and context injection into WebSocket messages.
**Dependencies:** OpenTelemetry SDK, trace context propagation, span creation at each stage.
**Why differentiating:** When a job fires late or fails, operators need to trace back to whether the issue was in materialization, dispatch, or execution. Full chain tracing is rare in schedulers.

#### F-OB-5: Audit Log for Schedule Changes and Manual Interventions
**What:** Immutable log of who changed what schedule definition, when, and what the before/after state was. Also logs manual interventions (pause, resume, cancel, replay).
**Who has it:** Temporal (event history captures all changes). Airflow (limited audit log in 2.x). No other system has built-in audit logging.
**Complexity:** Medium. Append-only audit table, capture before/after state on mutations, include actor identity.
**Dependencies:** Authentication context (who), change capture hooks on schedule mutations.
**Why differentiating:** Critical for compliance and incident investigation. Most schedulers require external audit solutions. Built-in audit logging is a meaningful operational advantage.

#### F-OB-6: Misfire Count and Backpressure Metrics
**What:** Metrics specifically tracking misfire occurrences (by policy type), backpressure events, quota exhaustion events, and saturation overrides.
**Who has it:** No compared system provides granular misfire metrics. Airflow tracks SLA misses but not misfire policy application.
**Complexity:** Low. Counter increments at misfire policy application points.
**Dependencies:** F-SP-6 (misfire policies), F-MT-4 (backpressure), metrics infrastructure.
**Why differentiating:** Unique to systems with rich misfire handling. Lets operators see how often the system is compensating for overload.

### Anti-Features

#### F-OB-X1: Built-In Dashboarding UI
**What:** Embedded web dashboard for viewing metrics, job status, and logs.
**Who has it:** Airflow (web UI), Temporal (web UI), Celery (Flower).
**Why NOT build:** Standard practice is to export metrics to Prometheus/Grafana and logs to ELK/Loki. Building a custom dashboard is high effort, low differentiation, and quickly becomes stale. Export data; let operators use their existing observability stack.

#### F-OB-X2: Log Aggregation / Storage
**What:** Scheduler stores and indexes application logs from task execution.
**Who has it:** Airflow (stores task logs, often in S3/GCS).
**Why NOT build:** Log storage is an infrastructure concern. Executors should emit logs to their own logging infrastructure. The scheduler should not be a log aggregator.

---

## 6. Failure Handling

### Table Stakes

#### F-FH-1: Automatic Retry on Failure
**What:** Jobs that fail are automatically retried up to a configured limit with backoff.
**Who has it:** All five systems support retries in some form. Temporal has the most sophisticated retry policies. Airflow has per-task retries. Celery has task retry. Quartz has misfire-based retry. db-scheduler has retry on dead execution.
**Complexity:** Medium. Job state machine (failed -> queued for retry), backoff computation, attempt tracking.
**Dependencies:** Job state machine, retry policy configuration, backoff algorithm.
**Why table stakes:** Transient failures (network blips, temporary DB issues, upstream service unavailability) are the norm. Without automatic retry, every failure requires manual intervention.

#### F-FH-2: Lease-Based Failure Detection
**What:** Workers hold time-limited leases on jobs/partitions. If the lease expires without renewal, the work is assumed failed and can be reassigned.
**Who has it:** Temporal (task queue timeout), db-scheduler (heartbeat-based dead execution detection), Quartz (cluster-level recovery based on lock timeout). Airflow uses different mechanisms per executor.
**Complexity:** Medium. Lease table, renewal loop, expiry detection, safe reassignment.
**Dependencies:** Lease model, heartbeat from workers, fencing tokens to prevent split-brain.
**Why table stakes:** Without failure detection, a crashed worker's jobs are stuck forever. Leases are the standard mechanism for distributed systems.

#### F-FH-3: Node Loss Recovery
**What:** When a scheduler node or executor dies, its work is detected and redistributed to surviving nodes without data loss.
**Who has it:** All distributed systems handle this. Temporal and Airflow handle it well. Quartz and db-scheduler rely on DB-level lock expiry.
**Complexity:** High. Involves lease expiry detection, partition reassignment, time wheel rebuild, and in-flight job reconciliation.
**Dependencies:** Lease infrastructure, partition ownership model, reconciliation logic.
**Why table stakes:** Node failures are routine in production. The system must self-heal without operator intervention.

### Differentiators

#### F-FH-4: Fencing Tokens for Split-Brain Prevention
**What:** Every lease includes a monotonically increasing fencing token. State transitions require presenting the correct fencing token, preventing a slow/partitioned node from making stale updates after its lease has been taken over.
**Who has it:** Temporal uses shard-level range IDs. No other compared system uses explicit fencing tokens.
**Complexity:** Medium. Monotonic token generation, token validation on every state-mutating DB operation, compare-and-swap semantics.
**Dependencies:** Lease model, token generation, CAS on state transitions.
**Why differentiating:** Most schedulers (Quartz, db-scheduler) rely on optimistic locking or row-level locks, which can still allow stale writes under network partitions. Fencing tokens are a stronger correctness guarantee.

#### F-FH-5: Configurable Failure Policies (Retry, Fail-Fast, Dead-Letter)
**What:** Per-task configurable failure behavior: retry with backoff (default), fail-fast (no retry, immediately mark failed), or dead-letter (move to DLQ after N retries).
**Who has it:** Temporal has configurable retry policies including non-retryable error types. Airflow has retries but no fail-fast or DLQ. Others have limited configurability.
**Complexity:** Medium. Policy model, integration with job state machine, DLQ infrastructure.
**Dependencies:** F-FH-1 (retry), F-EM-7 (dead-letter queue), job state machine.
**Why differentiating:** Different tasks have different failure semantics. An idempotent notification can retry aggressively; a financial transaction should fail-fast and alert. Per-task policies are rare.

#### F-FH-6: Partition Rebalance with Reconciliation
**What:** When partitions move between scheduler nodes (due to scaling or failure), the new owner rebuilds its time wheel from DB state and reconciles in-flight jobs.
**Who has it:** Temporal does this internally. No other compared system has explicit partition rebalance with reconciliation (they use simpler competing-consumer models).
**Complexity:** High. Rebuild memory wheel from DB buckets, identify in-flight jobs for the partition, reconcile lease states, apply misfire policies for anything that became overdue during the transition.
**Dependencies:** Partition model, lease infrastructure, time wheel rebuild, misfire policy application.
**Why differentiating:** Clean partition handoff with reconciliation is much better than the "hope nothing was in-flight" approach of simpler systems. Enables true horizontal scaling without correctness gaps.

#### F-FH-7: Graceful Drain for Maintenance
**What:** Signal a node to stop accepting new work and finish in-flight tasks before shutting down. Control plane command over the push channel.
**Who has it:** Temporal (worker drain). Airflow (celery worker --pool-shutdown). Limited in Quartz and db-scheduler.
**Complexity:** Medium. Drain command via push channel, stop lease renewal, wait for in-flight completion, signal ready for shutdown.
**Dependencies:** Push command infrastructure, lease model, graceful shutdown hooks.
**Why differentiating:** Most schedulers require kill-and-recover rather than graceful drain. Drain support enables zero-downtime deployments and maintenance windows without job loss.

### Anti-Features

#### F-FH-X1: Automatic Rollback / Compensation
**What:** On failure, automatically execute compensating actions to undo partial effects (saga pattern).
**Who has it:** Temporal (saga pattern support via workflows).
**Why NOT build:** This is workflow orchestration, not scheduling. Compensating transactions require application-specific logic that the scheduler cannot generalize. Leave this to application handlers or a dedicated workflow engine.

#### F-FH-X2: Circuit Breaker at Scheduler Level
**What:** Automatically stop dispatching jobs to a handler/endpoint that is consistently failing.
**Who has it:** Some service mesh / API gateway implementations. Not built into any of the compared schedulers.
**Why NOT build (v1):** Circuit breaking is better implemented at the executor or infrastructure level (service mesh, load balancer). The scheduler should continue dispatching; the executor or handler should manage upstream circuit state. Adding circuit breaking to the scheduler couples it too tightly to execution concerns.

---

## Feature Dependency Graph

```
F-SP-1 (Cron) -----> F-SP-4 (Timezone)
F-SP-2 (One-Time) --> F-SP-5 (Lifecycle)
F-SP-3 (Interval) --> F-SP-5 (Lifecycle)
F-SP-1/2/3 ---------> F-SP-6 (Misfire Policies)
F-SP-6 -------------> F-MT-4 (Tenant Backpressure)

F-EM-1 (At-Least-Once) --> F-FH-2 (Lease Detection)
F-EM-2 (Distributed) ----> F-EM-8 (Partition Scaling)
F-EM-3 (Retry) ----------> F-EM-7 (Dead-Letter Queue)
F-EM-3 (Retry) ----------> F-FH-5 (Failure Policies)
F-EM-5 (Push/Pull) ------> F-FH-7 (Graceful Drain)

F-DH-1 (Basic DAG) ------> F-DH-2 (Resolution Modes)
F-DH-1 (Basic DAG) ------> F-DH-3 (Dependency Timeout)
F-DH-1 (Basic DAG) ------> F-DH-4 (Cross-Schedule Deps)

F-MT-1 (Isolation) -------> F-MT-2 (Quotas)
F-MT-2 (Quotas) ----------> F-MT-3 (Priority)
F-MT-2 (Quotas) ----------> F-MT-4 (Backpressure)

F-FH-2 (Lease) -----------> F-FH-4 (Fencing Tokens)
F-FH-3 (Node Recovery) ---> F-FH-6 (Partition Reconciliation)

F-OB-1 (Metrics) ---------> F-OB-6 (Misfire Metrics)
F-OB-2 (Logging) ---------> F-OB-4 (Trace Chain)
```

---

## Implementation Priority Guidance

### Phase 1: Foundation (Must Ship)
All table stakes features. Without these, the system is not viable:
- F-SP-1, F-SP-2, F-SP-3, F-SP-4, F-SP-5 (scheduling primitives)
- F-EM-1, F-EM-2, F-EM-3, F-EM-4 (execution fundamentals)
- F-DH-1 (basic dependencies -- core to Tick Engine's value prop)
- F-MT-1, F-MT-2 (multi-tenancy -- core design goal)
- F-OB-1, F-OB-2, F-OB-3 (observability basics)
- F-FH-1, F-FH-2, F-FH-3 (failure handling basics)

### Phase 2: Differentiation (Competitive Advantage)
Features that make Tick Engine better than alternatives:
- F-SP-6 (misfire policies -- 5 strategies with grace windows)
- F-EM-5 (push-hint/pull-claim -- unique dispatch pattern)
- F-EM-6 (idempotency keys -- framework-level exactly-once)
- F-EM-7 (dead-letter queue -- operational necessity)
- F-EM-8 (partition-based scaling -- clean horizontal growth)
- F-DH-2 (all/any/threshold -- flexible dependency resolution)
- F-FH-4 (fencing tokens -- strong correctness)
- F-FH-5 (configurable failure policies)
- F-FH-6 (partition reconciliation)
- F-OB-4 (end-to-end trace chain)
- F-OB-5 (audit log)

### Phase 3: Polish (Operational Excellence)
Features that make Tick Engine pleasant to operate at scale:
- F-SP-7 (dynamic schedule creation -- already natural for API-driven design)
- F-MT-3 (per-tenant priority)
- F-MT-4 (tenant-level backpressure)
- F-DH-3 (dependency timeouts)
- F-DH-4 (cross-schedule dependencies)
- F-FH-7 (graceful drain)
- F-OB-6 (misfire/backpressure metrics)

---

## Key Insights for Tick Engine

1. **The gap Tick Engine fills:** No existing system combines a lightweight DB-backed scheduler (like db-scheduler) with DAG dependencies (like Airflow) and multi-tenancy (like Temporal namespaces) without becoming a full workflow engine. Tick Engine lives in this gap.

2. **Misfire handling is an underserved area.** Quartz's misfire policies are notoriously confusing. Airflow's boolean catchup flag is insufficient. Temporal sidesteps the problem with durable execution. Tick Engine's five-policy model with grace windows and backpressure integration is genuinely novel.

3. **Push-hint/pull-claim is architecturally unique.** No compared system uses this exact pattern. It offers better latency than pure polling without sacrificing the correctness guarantees of DB-authoritative dispatch.

4. **Multi-tenancy from v1 is the right call.** Retrofitting tenant isolation is notoriously difficult. Temporal and Airflow both struggled with this. Building it from the start avoids the most painful refactoring.

5. **The biggest risk is scope creep toward workflow orchestration.** Temporal and Airflow are gravitational attractors. The anti-features list (durable execution, data passing, dynamic DAGs, compensation) must be enforced as hard boundaries.

---

*Research completed: 2026-02-21*
