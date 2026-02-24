# Distributed Scheduling System Concepts

This document captures the conceptual model for a distributed scheduling system that supports dynamic high-volume scheduled tasks (e.g., order cancellations) and cron-like jobs with dependencies. The design target is ~1000 QPS per node with horizontal scale-out.

## Outline

- Core Objects
- Key Relationships
- Functional Requirements
- Correctness Requirements
- Scale-Out Requirements (1000 QPS per node)
- Reliability Requirements
- Performance Requirements
- Observability Requirements
- Security and Isolation Requirements
- Architecture Proposal
- Object Schema Definition
- Operational Semantics
- Indexing and Dispatch: Multi-Tier Time Wheel Suitability
- Cluster Signaling: Push Hints and Commands
- Implementation Guidance
- Failure Modes and Recovery
- Consistency and Concurrency
- Tuning Knobs
- Data Retention and Cleanup
- State Transition Diagrams

## Core Objects

- Tenant / Namespace: Isolation boundary for schedules, quotas, and policies.
- ScheduleDefinition: Immutable or versioned definition of when to run.
  - type: one_time, cron, interval
  - timezone, start_at, end_at, misfire_policy
- ScheduleState: Mutable state for a ScheduleDefinition.
  - status: active, paused, disabled, deleted
  - last_fire_time, next_fire_time, last_materialized_time
- Occurrence: Concrete time instance produced from a schedule.
  - scheduled_time, generation, dedupe_key
- TaskDefinition: What to execute.
  - handler/endpoint, payload template, idempotency key schema, timeout
- Job: Concrete task created from an occurrence plus resolved payload.
  - job_id, scheduled_time, priority, partition_key
- Run: An execution attempt of a job.
  - run_id, attempt, start/end, result, error, retry_at
- Dependency: Directed edge between schedules or jobs.
  - dependency_type: all, any, threshold
  - condition, timeout
- DependencyState: Current resolution status for a dependent job.
  - pending, ready, blocked, failed
- RetryPolicy: Backoff, max attempts, retry window, jitter
- ResourcePolicy: Concurrency limits, rate limits, per-tenant quotas
- Lease: Ownership token for partitions and in-flight jobs.
  - holder, expires_at, renewals
- DeadLetter: Terminal storage for failed jobs after retries are exhausted
- AuditLog: Immutable history of scheduling changes and executions

## Key Relationships

- Tenant owns many ScheduleDefinition instances.
- ScheduleDefinition produces Occurrence instances.
- Occurrence materializes Job instances.
- Job has many Run attempts.
- Dependency links ScheduleDefinition or Job nodes in a DAG.
- DependencyState gates job creation or job release.
- ResourcePolicy applies to Tenant or TaskDefinition.
- Lease is tied to partitions and job ownership.

## Functional Requirements

- Create, update, pause, resume, delete schedules.
- Support one-time tasks and cron/interval schedules.
- Materialize occurrences deterministically with idempotent dedupe.
- Enforce dependencies before job release.
- Provide retry policy with backoff and limits.
- Allow cancellation of pending jobs.
- Support per-tenant quotas and priority.

## Correctness Requirements

- At-least-once delivery for jobs; exactly-once effect via idempotent handlers.
- No duplicate occurrences per schedule/time (dedupe required).
- Dependency ordering enforced for ready release.
- Lease expiration must safely reassign work without loss.
- Updates to schedules are versioned and atomic.

## Scale-Out Requirements (1000 QPS per node)

- Horizontal sharding by partition_key and/or time buckets.
- Partition ownership via leases with heartbeats.
- Local time index per partition for due occurrences.
- Rebalancing without downtime using lease handoff.
- Separate control plane (APIs, definitions) from data plane (materialization, dispatch).

## Reliability Requirements

- Durable storage for schedule definitions and job states.
- Recovery on node loss: re-scan due buckets and re-lease jobs.
- Dead-letter queue for exhausted retries.
- Backpressure when queues or quotas are exceeded.

## Performance Requirements

- O(log N) or amortized O(1) access to due occurrences per partition.
- Batching for occurrence materialization and job dispatch.
- Minimal write amplification on schedule updates.

## Observability Requirements

- Metrics: due lag, job latency, retry rates, misfires, lease churn.
- Tracing: schedule -> occurrence -> job -> run chain.
- Audit log for definition changes and manual interventions.

## Security and Isolation Requirements

- Tenant isolation for data and quotas.
- Authz on schedule/definition modification.
- Payload encryption for sensitive task data.

## Architecture Proposal

### Planes and Components
- Control plane: Manager API, definition store, policy and quota enforcement, DAG validator, change log.
- Data plane: Scheduler workers, occurrence and job store, dispatcher, executors.
- Dependency resolver: standalone service or co-located with scheduler workers.
- Signaling: persistent push channel for hints and commands, pull path is authoritative.

### Data Flow Summary
- Create or update schedule: Manager writes definition, updates schedule_state, emits change event.
- Materialize: Scheduler leases partition, computes due occurrences, applies misfire policy, inserts occurrences and jobs.
- Dispatch: Executor leases jobs, executes, reports run results.
- Resolve dependencies: completion events update dependency_state and release dependents.

### Ownership and Partitioning
- Partition by `hash(tenant_id, schedule_id)` or `hash(tenant_id, partition_key)`.
- Use lease TTLs with renewal and fencing tokens to prevent split-brain.
- Rebalance by expiring leases; new owners rebuild indices and reconcile due windows.

### High-Level Layout (ASCII)

```text
          +---------------------+        +-----------------------+
          | Manager (CRUD/API)  |        | Dependency Resolver   |
          +----------+----------+        +-----------+-----------+
                     |                               |
              [definitions]                   [completion events]
                     |                               |
                     v                               v
          +----------+-------------------------------+-----------+
          |                 Durable Store                       |
          | schedules, occurrences, jobs, runs, deps, leases     |
          +----------+-------------------------------+-----------+
                     |                               ^
          [partition leases]                          |
                     v                               |
          +----------+----------+        [run results]
          | Scheduler Workers  |----------------------+
          +----------+----------+
                     |
              [job hints]
                     v
          +----------+----------+
          | Executors (svc)     |
          +---------------------+
```

## Object Schema Definition

### tenants
Fields: `tenant_id` (PK), `name`, `status`, `created_at`, `updated_at`
Indexes: `tenant_id` (PK), `status`

### schedule_definitions
Fields: `schedule_id` (PK), `tenant_id`, `version`, `type` (`one_time`|`cron`|`interval`), `cron_expr`, `interval_ms`, `timezone`, `start_at`, `end_at`, `misfire_policy`, `payload_template`, `handler_ref`, `idempotency_key_tpl`, `created_at`, `updated_at`
Indexes: `schedule_id` (PK), (`tenant_id`, `schedule_id`), (`tenant_id`, `type`)

### schedule_states
Fields: `schedule_id` (PK/FK), `tenant_id`, `status` (`active`|`paused`|`disabled`|`deleted`), `last_fire_time`, `next_fire_time`, `last_materialized_time`, `pause_reason`, `updated_at`
Indexes: `schedule_id` (PK), (`tenant_id`, `status`), (`tenant_id`, `next_fire_time`)

### occurrences
Fields: `occurrence_id` (PK), `schedule_id`, `tenant_id`, `scheduled_time`, `generation`, `state` (`due`|`materialized`|`skipped`), `dedupe_key`, `created_at`
Indexes: `occurrence_id` (PK), `dedupe_key` (unique), (`tenant_id`, `scheduled_time`), (`schedule_id`, `scheduled_time`)

### jobs
Fields: `job_id` (PK), `tenant_id`, `schedule_id`, `occurrence_id`, `scheduled_time`, `priority`, `partition_key`, `state` (`queued`|`leased`|`running`|`succeeded`|`failed`|`deadletter`|`canceled`), `payload`, `timeout_ms`, `idempotency_key`, `created_at`, `updated_at`
Indexes: `job_id` (PK), `idempotency_key` (unique), (`tenant_id`, `state`, `scheduled_time`), (`partition_key`, `state`), (`occurrence_id`)

### runs
Fields: `run_id` (PK), `job_id`, `tenant_id`, `attempt`, `state` (`started`|`completed`|`timeout`|`aborted`), `start_at`, `end_at`, `result_code`, `error`, `retry_at`
Indexes: `run_id` (PK), (`job_id`, `attempt`), (`tenant_id`, `retry_at`)

### dependencies
Fields: `dependency_id` (PK), `tenant_id`, `from_ref_type` (`schedule`|`job`), `from_ref_id`, `to_ref_type`, `to_ref_id`, `mode` (`all`|`any`|`threshold`), `threshold`, `timeout_at`, `created_at`
Indexes: `dependency_id` (PK), (`tenant_id`, `to_ref_type`, `to_ref_id`), (`tenant_id`, `from_ref_type`, `from_ref_id`)

### dependency_states
Fields: `dependency_state_id` (PK), `tenant_id`, `to_job_id`, `state` (`pending`|`ready`|`blocked`|`failed`), `resolved_at`, `updated_at`
Indexes: `dependency_state_id` (PK), (`tenant_id`, `to_job_id`), (`tenant_id`, `state`)

### leases
Fields: `lease_id` (PK), `tenant_id`, `resource_type` (`partition`|`job`), `resource_id`, `holder`, `expires_at`, `renewed_at`
Indexes: `lease_id` (PK), (`resource_type`, `resource_id`) (unique), (`holder`, `expires_at`)

### retry_policies
Fields: `policy_id` (PK), `tenant_id`, `max_attempts`, `backoff_type`, `base_delay_ms`, `max_delay_ms`, `jitter`, `retry_window_ms`
Indexes: `policy_id` (PK), (`tenant_id`)

### dead_letters
Fields: `dead_id` (PK), `tenant_id`, `job_id`, `final_error`, `final_state`, `created_at`
Indexes: `dead_id` (PK), (`tenant_id`, `created_at`), (`job_id`)

## Operational Semantics

### Misfire Policy
Misfire policy defines what to do when an occurrence is past due at evaluation time (e.g., scheduler outage, backlog, or pause).
- `skip`: Drop missed occurrences entirely.
- `fire_now`: Run exactly once as soon as possible.
- `catch_up`: Run all missed occurrences, optionally capped.
- `next_only`: Skip past ones and schedule only the next future occurrence.
- `clamp`: Treat any past occurrence as "now" and run once.

Common knobs:
- `grace_window`: Maximum lateness allowed before a misfire decision is applied.
- `max_catchup`: Upper limit on how many missed occurrences to execute.
- `backpressure_policy`: Override to `skip` or `next_only` when queues are saturated.

### Occurrence Semantics
- An occurrence represents one scheduled time slot, identified by (`schedule_id`, `scheduled_time`) and a `dedupe_key`.
- It is created in `due`, then either `materialized` into a job or `skipped` by misfire policy.
- `generation` can increment when schedule definitions change, allowing safe recomputation and dedupe.

### Idempotency and Dedupe
- Occurrences are deduped by (`schedule_id`, `scheduled_time`) or `dedupe_key`.
- Jobs carry an `idempotency_key` to guarantee exactly-once effects at the handler.
- Duplicate job submissions should be safe and no-op at the worker layer.

### Dependency Semantics
- Dependencies form a DAG; cycles are rejected at creation/update.
- Resolution policies: `all`, `any`, or `threshold` over upstream completions.
- A dependency may specify a timeout that fails or unblocks the dependent job.

### Lease Semantics
- Leases grant temporary ownership of partitions or jobs.
- Expired leases can be stolen to recover from node failures.
- Lease renewal must be frequent enough to prevent flapping under normal load.

## Indexing and Dispatch: Multi-Tier Time Wheel Suitability

A multi-tier time wheel that spans memory and DB can be a good fit for indexing and dispatch at high QPS, as long as coarse time resolution and added operational complexity are acceptable.

Why it works well:
- O(1) enqueue/dequeue in the hot path for near-term tasks.
- Batch promotion from DB buckets reduces expensive range scans.
- Predictable CPU under sustained load.

Recommended shape:
- Tier 0 (memory wheel): Holds tasks due in the next N minutes/hours for each partition.
- Tier 1 (DB buckets): Stores tasks by coarse time bucket (minute/hour/day).
- Promotion loop: Periodically load upcoming buckets into memory, dedupe, and materialize jobs.

Hard requirements:
- DB remains the durable source of truth; memory wheel is a cache.
- Idempotent materialization via dedupe key (`schedule_id`, `scheduled_time`).
- Lease-based partitioning: only one worker owns a partition's wheel.
- Restart reconciliation: rebuild memory wheel from DB buckets.
- Apply misfire policy during promotion or dispatch.

Tradeoffs:
- Precision vs CPU: smaller ticks increase overhead; larger ticks add jitter.
- Added complexity: promotion, reconciliation, and dedupe logic.
- Rebalancing cost: moving partitions requires rebuilding wheels.

When to choose:
- High QPS with bounded latency requirements and acceptable jitter.
- Willingness to operate a dual-layer index (DB buckets + memory wheel).

When to avoid:
- Strict millisecond precision requirements.
- Preference for simpler single-index DB scanning with batching.

### Promotion and Dispatch Loop (ASCII)

```text
                +------------------------+
                |  DB Time Buckets       |
                | (minute/hour/day)      |
                +-----------+------------+
                            |
                     [promotion window]
                            |
                            v
                +------------------------+
                | Memory Time Wheel      |
                | (near-term slots)      |
                +-----------+------------+
                            |
                     [tick / dequeue]
                            |
                            v
                +------------------------+
                | Materialize Occurrence |
                | + Deduplicate          |
                +-----------+------------+
                            |
                            v
                +------------------------+
                | Job Queue (DB)         |
                | state=queued           |
                +-----------+------------+
                            |
                      [lease + dispatch]
                            |
                            v
                +------------------------+
                | Executor/Worker        |
                +-----------+------------+
                            |
                      [run result]
                            |
                            v
                +------------------------+
                | Update Run/Job State   |
                | + Retry/Deadletter     |
                +------------------------+
```

## Cluster Signaling: Push Hints and Commands

### Push-Hint / Pull-Claim Pattern
Persistent connections (e.g., WebSocket or gRPC streams) can be used to push best-effort "job hints" to executors. The executor then pulls and leases the actual jobs from the durable store.

Key points:
- Hints are best-effort and may be dropped or duplicated.
- The pull path is authoritative; only DB leases grant ownership.
- Hints should include routing metadata such as `partition_key`, `queue`, or `task_type`.
- Backpressure: executors can ignore or throttle hint-triggered pulls.
- Reconnect behavior: executors should poll immediately after reconnect.

### Push Commands (Control Plane Signals)
The same push channel can carry control commands, but the durable store remains the source of truth.

Common commands:
- pause/resume a partition or tenant
- drain an executor (stop leasing new jobs)
- rebalance or hand off partitions
- reload schedule cache/config
- throttle or boost concurrency temporarily

Safety requirements:
- Authenticate and authorize all commands.
- Include `command_id`, `version`, and `ttl` for idempotency and replay safety.
- Require an ack/heartbeat; persist final state changes to the DB.

## Implementation Guidance

### Service Split (Simple, Scalable)
- Manager node: CRUD, validation, versioning, dependency DAG checks, quota enforcement.
- Scheduler node: main loop, occurrence materialization, misfire policy, dedupe, job enqueue.
- Executor (embedded in business services): pull jobs, execute handlers, report results.

### Minimal APIs
- `CreateSchedule`, `UpdateSchedule`, `PauseSchedule`, `ResumeSchedule`, `DeleteSchedule`
- `ListDueSchedules(partition, window)` for scheduler loops
- `EnqueueJobs(occurrences)` with dedupe safeguards
- `LeaseJobs(partition_key, limit)` and `StartRun(job_id)`
- `CompleteRun(job_id, result)` and `Heartbeat(job_id)`
- `ResolveDependencies(job_id)` (scheduler or resolver service)

### Partitioning and Leasing
- Partition by `hash(tenant_id, schedule_id)` or `hash(tenant_id, partition_key)`.
- Use leases with short TTLs and renewals to prevent split-brain.
- Rebalance by expiring leases; new owners rebuild in-memory indices.

### Occurrence Materialization Loop
- Read due schedules by `next_fire_time` within a window.
- Compute occurrences deterministically; apply misfire policy.
- Insert occurrences with dedupe key (`schedule_id`, `scheduled_time`).
- Materialize jobs in batches; mark occurrences as `materialized` or `skipped`.

### Job Dispatch and Execution
- Executors pull and lease jobs; DB lease is authoritative.
- Enforce idempotency key at executor to ensure exactly-once effects.
- Apply retry policy on failure; transition to deadletter on exhaustion.

### Dependencies
- Enforce DAG at definition time; reject cycles.
- On job completion, update dependency states and release dependents.
- Timeouts should fail or unblock dependent jobs based on policy.

### Misfire and Backpressure
- Keep a per-schedule `grace_window`.
- Under saturation, switch to `skip` or `next_only` for affected schedules.
- Apply tenant quotas before materialization to avoid queue blowups.

### Storage and Indexing
- Durable store is the source of truth for schedules, occurrences, jobs, runs.
- Index `next_fire_time` for schedule scans and `state` + `scheduled_time` for jobs.
- Use unique constraints on `dedupe_key` and `idempotency_key`.

### Observability and Operations
- Track due lag, queue depth, lease churn, retries, and misfire counts.
- Periodically reconcile overdue occurrences and stuck jobs.
- Provide audit logs for schedule changes and manual interventions.

## Failure Modes and Recovery

- Scheduler node loss: lease expires, another scheduler replays due windows, occurrence dedupe prevents duplicates.
- Executor crash: job lease expires, job returns to `queued`, idempotency prevents double effects.
- Network partition: fence with lease tokens; only the token holder can commit state transitions.
- Clock skew: prefer UTC from a shared time source; keep tick size tolerant to minor skew.
- DB outage: pause materialization and dispatch; resume with misfire policy when storage recovers.

## Consistency and Concurrency

- Schedule updates use optimistic version checks to avoid lost updates.
- Occurrence creation and job enqueue should be transactional where possible.
- Job state transitions use compare-and-swap semantics on `state` and `lease_id`.
- Dependency resolution must be idempotent and safe for replay.

## Tuning Knobs

- `schedule_scan_window`: how far ahead to compute next occurrences.
- `promotion_window`: how far ahead to load DB buckets into memory.
- `tick_size`: granularity of the time wheel or due scan.
- `lease_ttl`: short enough for recovery, long enough to avoid churn.
- `batch_size`: occurrences and jobs per write batch.
- `max_inflight`: per-tenant or per-executor concurrency limit.
- `misfire_grace_window`: acceptable lateness before misfire handling.

## Data Retention and Cleanup

- TTL for completed runs and jobs to control storage growth.
- Archive audit logs to cheaper storage for long-term analysis.
- Retain deadletters with searchable metadata for debugging and replay.

## State Transition Diagrams

### Schedule State

```text
[*] --> active
active --pause--> paused --resume--> active
active --disable--> disabled --delete--> deleted
paused --disable--> disabled
active --delete--> deleted
```

### Occurrence State

```text
[*] --> due
due --materialize--> materialized --> [*]
due --misfire--> skipped --> [*]
```

### Job State

```text
[*] --> queued --lease--> leased --start--> running
running --success--> succeeded
running --error--> failed --retry--> queued
failed --retries_exhausted--> deadletter
queued --cancel--> canceled
leased --cancel--> canceled
running --abort--> canceled
```

### Run State

```text
[*] --> started --finish_ok--> completed
started --timeout--> timeout
started --abort--> aborted
```

### Dependency State

```text
[*] --> pending --deps_met--> ready --> [*]
pending --deps_failed--> blocked --finalize--> failed
pending --timeout--> failed
```
