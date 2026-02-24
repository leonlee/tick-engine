# Feature Landscape: v1.1 Runtime Engine

**Domain:** Distributed scheduling engine -- runtime execution layer
**Researched:** 2026-02-24
**Scope:** NEW features for v1.1 only. v1.0 features (CRUD, scheduling primitives, partition leasing, occurrence materialization, job execution, retry, DLQ, audit log, cycle detection) are already shipped.

---

## Existing v1.0 Foundation (Dependencies Available)

These are already built and serve as dependencies for v1.1 features:

| Existing Capability | Where It Lives | v1.1 Features That Depend On It |
|---|---|---|
| Materializer tick loop (1s ticker, per-partition) | `scheduler/materializer.go` | Time wheel replaces its DB-polling inner loop |
| Dispatcher with semaphore, handler registry, retry | `dispatch/dispatcher.go` | WebSocket dispatch replaces in-process goroutine model |
| Job state machine (queued/running/succeeded/failed/dead_lettered) | `domain/job.go` | DAG resolution adds "blocked" gating before queued |
| Tenant quotas (max_schedules, max_concurrent_jobs, qps) | `domain/tenant.go` | Backpressure extends with saturation overrides |
| Partition leasing with fencing tokens | `partition/lease_store.go` | Time wheel is per-partition, control plane sends rebalance |
| DAG cycle detection at definition time | `service/dag.go` | Runtime resolution evaluates dependencies at job creation |
| Run tracking with attempts | `domain/run.go` | History API queries runs table with filtering |
| Dead-letter queue with metadata | `dispatch/dispatcher.go` | Retention TTL applies to DLQ archival |
| slog-based logging throughout | all packages | Structured logging adds correlation fields |
| ScheduleDefinition.DependsOn field | `domain/schedule.go` | Runtime DAG resolution reads this at materialization |

---

## 1. Two-Tier Time Wheel

### Table Stakes

#### F-TW-1: Per-Partition Memory Wheel with 1-Second Tick
**What:** In-memory time wheel per owned partition. Array of 60 slots (one per second in the current minute), each slot holding a list of occurrence references. Ticker pops the current slot every second and fires materialization.
**Complexity:** Medium
**Dependencies on v1.0:** Replaces the inner loop of `Materializer.tick()` which currently queries DB every tick. Partition ownership from `PartitionOwner` interface unchanged.
**Why table stakes:** The entire v1.1 milestone exists to move from DB-polling to time wheel dispatch. Without this, the project has no purpose. Current DB polling at 1s intervals creates unnecessary load at scale.
**Implementation notes:** Use a circular buffer `[60][]OccurrenceRef`. On tick, drain `slots[currentSecond]`. When the minute rolls over, the wheel wraps. Go's `time.Ticker` at 1s is sufficient; no need for custom clock.

#### F-TW-2: DB Minute-Buckets as Source of Truth
**What:** Occurrences stored in DB with a `minute_bucket` column (truncated to minute). The DB remains the authoritative source. Memory wheel is a read-through cache.
**Complexity:** Low
**Dependencies on v1.0:** `occurrences` table already exists with `scheduled_time`. Add `minute_bucket` as a computed/indexed column or derive it from `scheduled_time` at query time.
**Why table stakes:** Per PROJECT.md locked decision: "DB remains the durable source of truth; memory wheel is a cache." Without DB buckets, restart recovery is impossible.
**Implementation notes:** Index on `(partition_id, minute_bucket, state)` enables efficient promotion queries. A minute bucket is simply `date_trunc('minute', scheduled_time)`.

#### F-TW-3: Promotion Window (DB to Memory)
**What:** Periodic promotion loop loads upcoming DB minute-buckets into the memory wheel. Configurable lookahead (default: 2 minutes ahead). Runs once per minute or on-demand after rebalance.
**Complexity:** Medium
**Dependencies on v1.0:** Uses existing `OccurrenceWriter` and `ScheduleQuerier` interfaces for DB reads.
**Why table stakes:** The wheel is useless without data in it. Promotion is the bridge between durable storage and fast dispatch. The promotion window determines how far ahead the system can see.
**Implementation notes:** Query: `SELECT * FROM occurrences WHERE partition_id = $1 AND minute_bucket BETWEEN $2 AND $3 AND state = 'due'`. Dedupe against already-loaded slots by `dedupe_key`.

#### F-TW-4: DB Reload and Reconcile on Partition Rebalance
**What:** When a partition ownership changes (detected via Raft membership or lease acquisition), the new owner rebuilds the memory wheel from DB minute-buckets, identifies any in-flight jobs for the partition, and reconciles their states.
**Complexity:** High
**Dependencies on v1.0:** `PartitionOwner.OwnedPartitions()` provides ownership changes. `FencedExec` pattern validates fencing tokens during reconciliation writes.
**Why table stakes:** Without reconciliation, partition handoff loses in-flight work. This is the correctness guarantee during horizontal scaling events.
**Implementation notes:** Reconciliation steps: (1) Load all due occurrences for the partition into wheel. (2) Query jobs in `queued`/`running` state for the partition. (3) Running jobs with expired heartbeats get timed out. (4) Apply misfire policy to any occurrences that became overdue during the handoff gap.

### Differentiators

#### F-TW-5: Tunable Promotion Window Per Node
**What:** Each node can configure its own promotion lookahead (e.g., 1 minute for low-latency nodes, 5 minutes for batch-heavy nodes). Exposed as a config knob.
**Complexity:** Low
**Dependencies on v1.0:** Config layer (`internal/config/config.go` using koanf).
**Why differentiating:** Most time wheel implementations use a fixed window. Per-node tuning lets operators optimize for their workload profile without code changes.
**Implementation notes:** Add `scheduler.promotion_window` to config.toml. Default 2m. Range: 1m-10m.

### Anti-Features

#### F-TW-X1: Redis or Cache Tier Between Memory and DB
**What:** Adding Redis or memcached as a third tier between the in-memory wheel and PostgreSQL.
**Why NOT build:** Per PROJECT.md out-of-scope decision. Two tiers (memory + DB) are sufficient. A cache tier adds operational complexity (cache invalidation, consistency), another failure mode, and another infrastructure dependency. The promotion window already serves as the "cache fill" mechanism.

#### F-TW-X2: Sub-Second Tick Precision
**What:** Tick resolution below 1 second (millisecond-level wheel slots).
**Why NOT build:** Per PROJECT.md constraint. 1-second granularity is the design target. Sub-second requires fundamentally different clock synchronization, increases CPU overhead per tick, and is not needed for the stated use cases (~1000 QPS of scheduled tasks, not real-time streaming).

---

## 2. WebSocket Dispatch (Push-Hint / Pull-Claim)

### Table Stakes

#### F-WS-1: Persistent WebSocket Connections (Scheduler <-> Executor)
**What:** Executors maintain persistent WebSocket connections to scheduler nodes. Connection includes authentication (tenant context), executor ID, and capability advertisement.
**Complexity:** Medium
**Dependencies on v1.0:** `api/server.go` already runs an HTTP server via chi. WebSocket upgrade on a new `/ws/executor` endpoint.
**Why table stakes:** The entire dispatch model for v1.1 requires persistent connections. Without WebSocket, there is no push channel and the system stays on DB polling.
**Implementation notes:** Use `coder/websocket` (formerly nhooyr/websocket) for idiomatic Go context support and low memory overhead (~2KB per connection). Prefer over gorilla/websocket for modern Go projects. Connection lifecycle: upgrade -> authenticate -> register in connection registry -> heartbeat loop -> graceful close.

#### F-WS-2: Push-Hint Messages (Scheduler to Executor)
**What:** When the time wheel fires a due occurrence and creates a job, the scheduler sends a lightweight hint message over WebSocket to the executor. Hint contains `{job_id, schedule_id, handler_ref, partition_key}`. Hints are best-effort -- dropped hints are safe because the pull path is authoritative.
**Complexity:** Medium
**Dependencies on v1.0:** Replaces the direct `m.dispatcher.Dispatch()` call in `materializer.go:300`. Instead of dispatching in-process, materializer publishes a hint over the WebSocket to the appropriate executor.
**Why table stakes:** The push half of push-hint/pull-claim. Without hints, executors must poll the DB continuously, which is the current v1.0 model. Hints reduce dispatch latency from poll-interval to near-zero.
**Implementation notes:** JSON-encoded hint messages. Include `hint_id` (ULID) for logging/dedup. Fan-out: scheduler picks executor based on partition affinity or round-robin among connected executors.

#### F-WS-3: Pull-Claim Job Acquisition (Executor from DB)
**What:** Upon receiving a hint (or on a poll timer as fallback), the executor claims the job from DB using `SELECT ... FOR UPDATE SKIP LOCKED`. The DB lease is the authoritative ownership grant, not the hint.
**Complexity:** Medium
**Dependencies on v1.0:** Extends existing `JobStore` interface. The `SELECT FOR UPDATE SKIP LOCKED` pattern is already conceptually present in the system (jobs table has state transitions).
**Why table stakes:** The pull half of push-hint/pull-claim. Without DB-authoritative claiming, the system cannot guarantee at-least-once delivery under hint loss, executor crashes, or duplicate hints.
**Implementation notes:** Query: `UPDATE jobs SET state = 'running', executor_id = $1, fencing_token = $2 WHERE job_id = $3 AND state = 'queued' RETURNING *`. The `RETURNING` clause confirms the claim succeeded (another executor may have claimed it first).

#### F-WS-4: Reconnection and Fallback Polling
**What:** When the WebSocket connection drops, the executor (a) attempts reconnection with exponential backoff, and (b) immediately falls back to periodic DB polling to ensure no jobs are missed during the disconnected window.
**Complexity:** Medium
**Dependencies on v1.0:** None new. Fallback polling is essentially the v1.0 dispatch model.
**Why table stakes:** WebSocket connections are unreliable in production (network partitions, load balancer timeouts, process restarts). Without fallback polling, a disconnected executor stops processing entirely.
**Implementation notes:** Reconnect backoff: 100ms, 200ms, 400ms, ... capped at 30s. During disconnection, poll DB every 1-2s (same as v1.0 tick interval). On reconnection, immediately request any missed hints or just rely on the next poll cycle.

### Differentiators

#### F-WS-5: Executor Connection Registry with Health Tracking
**What:** Scheduler maintains an in-memory registry of connected executors with their last-seen heartbeat, claimed partitions, current load (active job count), and capabilities. Used for intelligent hint routing.
**Complexity:** Medium
**Dependencies on v1.0:** New component. Integrates with partition manager for affinity-based routing.
**Why differentiating:** Enables load-aware dispatch (send hints to least-loaded executor), partition affinity (prefer executors that already have handler state for a partition), and operational visibility (which executors are connected, what are they doing).
**Implementation notes:** `sync.Map` or mutex-protected map keyed by executor ID. Updated on connection, heartbeat, claim, and completion events.

### Anti-Features

#### F-WS-X1: gRPC Transport
**What:** Use gRPC streaming instead of WebSocket for executor connections.
**Why NOT build:** Per PROJECT.md locked decision. WebSocket was chosen for HTTP compatibility and simpler operational model. gRPC would require protobuf schema management, gRPC-specific load balancers, and different debugging tools. WebSocket is sufficient for the push-hint pattern.

#### F-WS-X2: Guaranteed Hint Delivery (At-Least-Once Hints)
**What:** Ensure every hint is delivered to at least one executor with acknowledgment and retry.
**Why NOT build:** Defeats the purpose of the pattern. Hints are deliberately best-effort. The DB pull path is the reliability mechanism. Adding delivery guarantees to hints duplicates the DB's role and adds complexity (hint queue, ack tracking, retry logic) without improving correctness.

---

## 3. DAG Runtime Dependency Resolution

### Table Stakes

#### F-DAG-1: Dependency State Tracking Per Job
**What:** When a job is created from an occurrence whose schedule has `depends_on`, create a `dependency_state` record in `pending` state. The job stays in `blocked` state (new state, between materialization and `queued`) until dependencies resolve.
**Complexity:** Medium
**Dependencies on v1.0:** `ScheduleDefinition.DependsOn` field already stores dependency schedule IDs. `service/dag.go` already does cycle detection at definition time. Need new `dependency_states` table and `blocked` state in job FSM.
**Why table stakes:** DAG dependencies are a core Tick Engine differentiator. v1.0 validated the DAG model at definition time; v1.1 must enforce it at runtime. Without state tracking, dependencies are decorative.
**Implementation notes:** New table: `dependency_states(id, tenant_id, job_id, upstream_schedule_id, upstream_job_id, mode, state, resolved_at)`. Job FSM update: add `JobStateBlocked` with transitions `blocked -> queued` (deps met) and `blocked -> failed` (deps failed/timed out).

#### F-DAG-2: Completion Event Propagation
**What:** When a job completes, query for downstream dependency_state records that reference its schedule, evaluate whether their gate condition is now met, and transition met dependencies from `pending` to `ready` (which unblocks the dependent job to `queued`).
**Complexity:** Medium-High
**Dependencies on v1.0:** `handleSuccess` in `dispatcher.go` is the completion point. Need to add a dependency resolution step after job completion.
**Why table stakes:** Dependencies without propagation are useless. This is the runtime enforcement mechanism.
**Implementation notes:** On job completion: (1) Query `dependency_states WHERE upstream_schedule_id = $1 AND state = 'pending'`. (2) For each, evaluate gate condition. (3) If met, transition dependent job from `blocked` to `queued`. Must be idempotent (safe for replay).

#### F-DAG-3: "All" Gate (Default)
**What:** Dependent job unblocks only when ALL upstream dependencies have completed successfully. If any upstream fails, the dependent job fails with `upstream_failed`.
**Complexity:** Medium
**Dependencies on v1.0:** F-DAG-1 (state tracking), F-DAG-2 (propagation).
**Why table stakes:** This is the most common and expected dependency behavior. Airflow's default trigger rule is `all_success`. Every DAG scheduler supports this. Without it, DAG dependencies are incomplete.
**Implementation notes:** For each pending dependency_state of a blocked job, check if all upstream jobs for the same occurrence window are in `succeeded` state. If any upstream is `failed`/`dead_lettered`, transition dependent to `failed` with reason "upstream_failed".

### Differentiators

#### F-DAG-4: "Any" Gate
**What:** Dependent job unblocks when ANY ONE upstream dependency completes successfully. The first successful upstream triggers the downstream. Remaining upstreams are ignored for gating purposes (they still run to completion).
**Complexity:** Medium
**Dependencies on v1.0:** F-DAG-1, F-DAG-2.
**Why differentiating:** Enables fan-out/race patterns. "Send notification via whichever channel responds first." Airflow has `one_success` trigger rule, but it is DAG-run scoped. No lightweight scheduler offers this.
**Implementation notes:** On any upstream completion, check if mode is `any` and at least one upstream succeeded. If so, transition dependent to `queued`. Must not double-trigger if multiple upstreams complete near-simultaneously (use CAS on dependency_state).

#### F-DAG-5: "Threshold" Gate
**What:** Dependent job unblocks when N of M upstream dependencies complete successfully. Configurable threshold per dependency definition.
**Complexity:** Medium-High
**Dependencies on v1.0:** F-DAG-1, F-DAG-2.
**Why differentiating:** Enables quorum patterns. "Process results once 3 of 5 data sources are ready." No compared scheduler offers threshold-based gating. Airflow does not have this.
**Implementation notes:** `dependencies` table needs a `threshold` column (integer). On upstream completion: count succeeded upstreams for this dependent job. If count >= threshold, unblock. Edge case: if (M - failed_count) < threshold, the gate can never be met -- fail the dependent early.

#### F-DAG-6: Dependency Timeout
**What:** If a dependency gate is not resolved within a configured duration, the dependent job either fails or is forcibly unblocked (configurable policy: `fail` or `force_run`).
**Complexity:** Medium
**Dependencies on v1.0:** F-DAG-1. Timeout monitoring can piggyback on the materializer's tick loop or a dedicated sweep.
**Why differentiating:** Without timeouts, a failed upstream can silently block downstream jobs forever. This is a well-known operational pain point with Airflow DAGs. Explicit dependency timeouts with configurable policy (fail vs. force-run) is rare.
**Implementation notes:** `dependencies` table needs a `timeout_ms` column. Sweep query: `SELECT * FROM dependency_states WHERE state = 'pending' AND created_at + timeout < now()`. Apply configured policy.

### Anti-Features

#### F-DAG-X1: Dynamic DAG Modification at Runtime
**What:** Adding or removing dependency edges while jobs are in-flight.
**Why NOT build:** Impossible to reason about correctness when the graph changes mid-execution. Per original FEATURES.md research. Modify the schedule definition version instead.

#### F-DAG-X2: Data Passing Between Dependent Jobs (XCom-style)
**What:** Output of upstream job automatically available as input to downstream job.
**Why NOT build:** Pushes the scheduler toward workflow engine territory. XCom is one of Airflow's most criticized features. Jobs should communicate through external stores or payload context.

---

## 4. Backpressure with Tenant Quotas

### Table Stakes

#### F-BP-1: Executor-Level Admission Control
**What:** Each executor enforces its `MaxConcurrentPerExecutor` limit (already exists in v1.0 as semaphore). When full, new hint-triggered claims are deferred -- the job stays in `queued` state in DB for later pickup.
**Complexity:** Low (already partially built)
**Dependencies on v1.0:** `Dispatcher.sem` channel already provides this for in-process execution. For WebSocket executors, the claim logic on the executor side needs the same semaphore gate.
**Why table stakes:** Without admission control, an executor accepting unbounded work will OOM or degrade. This is the first line of backpressure defense.
**Implementation notes:** Executor tracks `activeJobs` count. Before claiming from DB, check `activeJobs < maxConcurrent`. If full, skip the hint and let another executor or a later poll pick it up.

#### F-BP-2: Tenant Concurrent Job Enforcement (Runtime)
**What:** At job claim time, check that the tenant's current running job count does not exceed `max_concurrent_jobs` from their quota config. If exceeded, leave the job queued.
**Complexity:** Low-Medium (partially built)
**Dependencies on v1.0:** `TenantQuotaConfig.MaxConcurrentJobs` and `JobStore.CountRunningForTenant()` already exist. `Dispatcher.Dispatch()` already checks this at line 170-189.
**Why table stakes:** Without runtime enforcement, tenant quotas are advisory. A burst of occurrences from one tenant could claim all executor capacity.
**Implementation notes:** Move the tenant concurrency check from the Dispatcher (which runs in-process) to the claim path that runs on the executor side. The check is: `SELECT COUNT(*) FROM jobs WHERE tenant_id = $1 AND state = 'running'`. If count >= quota, skip claim.

#### F-BP-3: Materializer-Level Backpressure (Queue Depth Check)
**What:** Before materializing a new batch of occurrences, check the current queue depth for the partition/tenant. If the queued job count exceeds a configurable high-water mark, switch the misfire policy to `skip` or `next_only` to prevent queue explosion.
**Complexity:** Medium
**Dependencies on v1.0:** Misfire policy application already exists in `scheduler/misfire.go`. Queue depth requires a new query: `SELECT COUNT(*) FROM jobs WHERE partition_id = $1 AND state = 'queued'`.
**Why table stakes:** Without materializer-level backpressure, a slow consumer causes unbounded queue growth. The materializer keeps creating jobs even when executors cannot keep up. This is the "insurmountable queue backlog" problem described in AWS's builder library.
**Implementation notes:** Config: `scheduler.backpressure_threshold` (default: 1000 queued jobs per partition). When exceeded, override misfire policy to `skip` for `catch_up` schedules. Log the override as a warning with misfire metrics.

### Differentiators

#### F-BP-4: Per-Tenant Saturation Override
**What:** When a specific tenant's queue depth exceeds their configured threshold (separate from the global partition threshold), apply tenant-specific backpressure: override misfire policy, throttle materialization rate, or pause the tenant's schedules temporarily.
**Complexity:** High
**Dependencies on v1.0:** F-BP-3 (queue depth monitoring), tenant quotas.
**Why differentiating:** Prevents noisy-neighbor cascading. One tenant falling behind should degrade gracefully for that tenant only, not affect other tenants sharing the same partition. No compared scheduler offers per-tenant backpressure at the materializer level.
**Implementation notes:** Per-tenant queue depth: `SELECT COUNT(*) FROM jobs WHERE tenant_id = $1 AND state = 'queued'`. Thresholds from tenant config JSONB (add `backpressure_threshold` to quota config). Override actions: (1) switch to `next_only` misfire, (2) reduce materialization batch size for tenant, (3) emit `tenant_backpressure_active` metric.

#### F-BP-5: Backpressure Signaling via WebSocket
**What:** Executor sends backpressure signals to the scheduler over the WebSocket channel when approaching capacity. The scheduler uses this to reduce hint rate or shift hints to less loaded executors.
**Complexity:** Medium
**Dependencies on v1.0:** F-WS-1 (WebSocket connections), F-WS-5 (connection registry).
**Why differentiating:** Proactive backpressure (executor tells scheduler "I'm busy") is more responsive than reactive backpressure (jobs pile up in DB before anyone notices). Enables the scheduler to make smarter routing decisions in real-time.
**Implementation notes:** Executor periodically sends `{type: "status", active_jobs: N, max_jobs: M}` over WebSocket. Scheduler updates connection registry. Hint routing prefers executors with `active_jobs / max_jobs < 0.8`.

### Anti-Features

#### F-BP-X1: Job Preemption (Kill Low-Priority to Run High-Priority)
**What:** When a high-priority tenant's job needs to run and all executors are full, kill a running low-priority job to make room.
**Why NOT build:** Preemption introduces extreme complexity (which job to kill, how to safely cancel, compensation logic). The at-least-once delivery guarantee means killed jobs would retry, potentially creating cascading preemption loops. Backpressure through queuing and quota enforcement is sufficient and much simpler.

---

## 5. Control Plane Commands

### Table Stakes

#### F-CP-1: Pause/Resume via Push Channel
**What:** Operator sends a pause command for a tenant, schedule, or partition over the WebSocket control channel. The scheduler stops materializing new occurrences for the target. Resume restarts materialization. Both commands are persisted to DB (schedule_states.state) for durability.
**Complexity:** Medium
**Dependencies on v1.0:** Schedule states already support `paused` state with transitions in `domain/schedule_state.go`. The new piece is delivering the command over WebSocket rather than only via REST API.
**Why table stakes:** Operational control during incidents is non-negotiable. "Stop firing this tenant's schedules NOW" must be fast (push, not poll). The REST API for pause/resume already exists; the push channel makes it real-time.
**Implementation notes:** Command message: `{type: "command", command: "pause", target_type: "tenant"|"schedule"|"partition", target_id: "...", command_id: "...", ttl: 30}`. Scheduler processes command, persists state change to DB, ACKs over WebSocket. Command is idempotent (re-pause is no-op).

#### F-CP-2: Drain Command
**What:** Signal an executor to stop claiming new jobs, finish in-flight work, and report when idle. Used for graceful shutdown during deployments or maintenance.
**Complexity:** Medium
**Dependencies on v1.0:** `Dispatcher.Stop()` already cancels active jobs and waits. Drain is a softer version: stop claiming, but let active jobs finish.
**Why table stakes:** Without drain, deployments require kill-and-recover. Drain enables zero-downtime rolling deployments. Every production system needs this.
**Implementation notes:** Command: `{type: "command", command: "drain", executor_id: "..."}`. Executor sets `draining = true`, stops pulling hints, waits for `activeJobs` to reach 0, then sends `{type: "drained"}`. Scheduler removes executor from hint routing.

### Differentiators

#### F-CP-3: Rebalance Command
**What:** Operator triggers a partition rebalance across the cluster. The scheduler computes a new partition assignment, drains affected partitions on old owners, and transfers ownership to new owners.
**Complexity:** High
**Dependencies on v1.0:** Raft membership already provides cluster topology. Partition assignment logic exists in `partition/assign.go`. Currently rebalance happens passively via lease TTL expiry. This adds an explicit, immediate rebalance path.
**Why differentiating:** Passive rebalancing (wait for lease expiry) can take minutes. Explicit rebalance enables immediate response to topology changes: new node joins, overloaded node needs relief, or operator wants to move work.
**Implementation notes:** (1) Compute new assignment via consistent hashing. (2) For each partition that moved: send drain command to old owner. (3) Old owner completes drain, releases lease. (4) New owner acquires lease, rebuilds wheel (F-TW-4). Use Raft to coordinate the rebalance plan atomically.

#### F-CP-4: Throttle Command
**What:** Temporarily adjust a tenant's or executor's concurrency limits via push command. Overrides the configured quota until explicitly reset or TTL expires.
**Complexity:** Medium
**Dependencies on v1.0:** Tenant quotas exist. This adds a temporary override layer.
**Why differentiating:** Enables real-time incident response: "Tenant X is causing problems, throttle them to 10 concurrent jobs for the next hour." Without this, operators must update the tenant config via API and remember to revert it.
**Implementation notes:** In-memory override map: `map[tenantID]ThrottleOverride{maxConcurrent, expiresAt}`. Checked before configured quotas. Periodically sweep expired overrides. Persist to DB for durability across restarts (optional -- TTL means overrides are short-lived).

#### F-CP-5: Command Idempotency and Safety
**What:** Every control plane command carries a `command_id` (ULID), `version` (for CAS), and `ttl` (seconds). Commands are idempotent (same command_id = no-op on replay). Expired commands are rejected.
**Complexity:** Low-Medium
**Dependencies on v1.0:** New. Command ID tracking table or in-memory set with TTL.
**Why differentiating:** Without idempotency, network retries can cause double-drain, double-pause, or stale commands executing after conditions have changed. Safety is critical for control plane operations.
**Implementation notes:** In-memory `map[commandID]time.Time` with TTL sweep. On command receipt: check if command_id seen, check if TTL expired, check version matches current state. Process or reject with reason.

### Anti-Features

#### F-CP-X1: Automated Scaling Decisions
**What:** System automatically adds/removes nodes based on load metrics.
**Why NOT build:** Autoscaling is an infrastructure concern (Kubernetes HPA, cloud auto-scaling groups). The control plane should expose metrics and accept commands, but not make scaling decisions. Mixing scheduling logic with infrastructure scaling creates coupling and split-brain risks.

---

## 6. Observability Metrics

### Table Stakes

#### F-OBS-1: Due Lag Metric
**What:** Histogram measuring the time between a job's `scheduled_time` and when it actually started executing. This is the single most important metric for a scheduler -- it answers "how late are we?"
**Complexity:** Low
**Dependencies on v1.0:** `job.ScheduledTime` and `run.StartedAt` already exist. Metric is computed at run creation time.
**Why table stakes:** Without due lag, operators cannot tell if the scheduler is falling behind. A growing due lag indicates capacity problems, materializer bottlenecks, or partition imbalance.
**Implementation notes:** Prometheus histogram: `tick_engine_due_lag_seconds{tenant_id, schedule_type}`. Computed as `run.StartedAt - job.ScheduledTime`. Use histogram buckets: 0.1, 0.5, 1, 2, 5, 10, 30, 60, 300s.

#### F-OBS-2: Job Latency Metric
**What:** Histogram measuring end-to-end job execution duration (from claim to completion/failure).
**Complexity:** Low
**Dependencies on v1.0:** `run.StartedAt` and `run.EndedAt` already tracked.
**Why table stakes:** Answers "how long do jobs take?" Needed for capacity planning and SLA monitoring.
**Implementation notes:** Prometheus histogram: `tick_engine_job_duration_seconds{tenant_id, handler_ref, status}`. Labels include status (succeeded/failed/timed_out) for error-rate derivation.

#### F-OBS-3: Retry Rate Metric
**What:** Counter tracking retry events by tenant and handler. Enables computing retry rate as retries / total_attempts.
**Complexity:** Low
**Dependencies on v1.0:** `handleRetry` in `dispatcher.go` is the instrumentation point.
**Why table stakes:** High retry rates indicate flaky handlers, upstream instability, or misconfigured timeouts. Must be visible for operational health.
**Implementation notes:** Prometheus counter: `tick_engine_job_retries_total{tenant_id, handler_ref, result_code}`. Increment in `handleRetry`.

#### F-OBS-4: Misfire Count Metric
**What:** Counter tracking misfire policy applications by type (skip, fire_now, catch_up, next_only, clamp).
**Complexity:** Low
**Dependencies on v1.0:** `logMisfireDecision` in `materializer.go` is the instrumentation point.
**Why table stakes:** Misfires indicate the scheduler was late or overloaded. Tracking by policy type shows how the system is compensating.
**Implementation notes:** Prometheus counter: `tick_engine_misfires_total{tenant_id, policy, action}`. Increment in `logMisfireDecision`.

#### F-OBS-5: Lease Churn Metric
**What:** Counter tracking partition lease acquisitions, releases, and expirations. High churn indicates instability (nodes flapping, network issues, aggressive TTLs).
**Complexity:** Low
**Dependencies on v1.0:** `partition/lease_store.go` is the instrumentation point.
**Why table stakes:** Lease churn directly impacts correctness (each ownership change triggers a wheel rebuild) and availability (during handoff, the partition is briefly unserved).
**Implementation notes:** Prometheus counters: `tick_engine_lease_acquisitions_total{partition_id}`, `tick_engine_lease_releases_total`, `tick_engine_lease_expirations_total`.

### Differentiators

#### F-OBS-6: Backpressure Event Metric
**What:** Counter tracking when backpressure is applied: materializer throttled, tenant saturated, executor at capacity.
**Complexity:** Low
**Dependencies on v1.0:** F-BP-3, F-BP-4 (backpressure features).
**Why differentiating:** No compared scheduler exposes granular backpressure metrics. Lets operators see how often and where the system is protecting itself.
**Implementation notes:** Prometheus counter: `tick_engine_backpressure_events_total{level, tenant_id}` where level is `executor`, `tenant`, or `partition`.

#### F-OBS-7: Prometheus /metrics Endpoint
**What:** HTTP endpoint exposing all metrics in Prometheus exposition format for scraping.
**Complexity:** Low
**Dependencies on v1.0:** `api/server.go` already has chi router. Add `promhttp.Handler()` at `/metrics`.
**Why differentiating:** Standard approach but still requires explicit implementation. Per PROJECT.md: "Export to Prometheus/Grafana" (no built-in dashboard).
**Implementation notes:** `prometheus/client_golang` library. Register all metrics at init. Expose via `promhttp.Handler()`. Avoid unbounded label cardinality (no job_id or run_id as labels).

#### F-OBS-8: Queue Depth Gauge
**What:** Gauge showing current number of jobs in each state (queued, running, blocked) per partition and tenant.
**Complexity:** Low-Medium
**Dependencies on v1.0:** Periodic query against jobs table, or maintain in-memory counters updated on state transitions.
**Why differentiating:** Real-time visibility into work distribution. Combined with due lag, enables detecting imbalanced partitions or stuck tenants.
**Implementation notes:** Prometheus gauge: `tick_engine_jobs_active{tenant_id, partition_id, state}`. Update on state transitions in the job repository layer. Periodically reconcile with DB to prevent drift.

### Anti-Features

#### F-OBS-X1: Built-In Dashboard UI
**What:** Embedded Grafana-like dashboard in the scheduler process.
**Why NOT build:** Per PROJECT.md out-of-scope. Export to Prometheus/Grafana. Building a dashboard is high effort, low differentiation, and becomes stale quickly.

#### F-OBS-X2: Distributed Tracing (OpenTelemetry) in v1.1
**What:** Full end-to-end distributed traces with span propagation across WebSocket boundaries.
**Why defer (not anti-feature):** Valuable but high complexity. Requires OpenTelemetry SDK, span propagation through WebSocket messages, trace context injection/extraction. Better suited for v1.2 after the runtime engine is stable. v1.1 should focus on metrics and structured logging.

---

## 7. Structured Logging with Correlation Fields

### Table Stakes

#### F-LOG-1: Correlation Fields on All Log Lines
**What:** Every log line includes `tenant_id`, `schedule_id`, `job_id`, and `run_id` (when available) as structured fields. Enables filtering all logs for a specific job or tenant.
**Complexity:** Low
**Dependencies on v1.0:** Already using `slog` throughout the codebase. Many log lines already include some of these fields (e.g., `"job_id", jobID` in dispatcher.go). Need systematic enforcement.
**Why table stakes:** Without consistent correlation fields, debugging production issues requires grepping for unstructured strings. With them, `job_id=01ABCDEF` instantly shows the full lifecycle.
**Implementation notes:** Create a `logging.WithCorrelation(ctx, tenantID, scheduleID, jobID, runID)` helper that returns a logger with all fields pre-attached. Pass this logger through the call chain. Go's `slog` supports `slog.With()` for adding persistent attributes.

#### F-LOG-2: JSON Output in Production
**What:** Logs emitted as JSON in production for machine parsing. Human-readable text format in development.
**Complexity:** Low
**Dependencies on v1.0:** Already using `slog`. Switch handler based on environment.
**Why table stakes:** JSON logs are required for any log aggregation pipeline (ELK, Loki, Datadog). Text logs are unstructured and unparseable at scale.
**Implementation notes:** `slog.NewJSONHandler(os.Stdout, opts)` for production. `slog.NewTextHandler(os.Stdout, opts)` for development. Configure via `logging.format` in config.toml.

#### F-LOG-3: Request ID / Trace ID Propagation
**What:** Every API request gets a request_id (already exists in `middleware/request_id.go`). This ID propagates through the materializer, dispatcher, and WebSocket channels so that the full chain from API call to job execution is traceable.
**Complexity:** Medium
**Dependencies on v1.0:** `middleware/request_id.go` already generates request IDs. Need to propagate through context into the scheduler/dispatcher layers and into WebSocket messages.
**Why table stakes:** The request ID middleware exists but currently only covers the API layer. For v1.1 with WebSocket dispatch, the correlation must extend across the WebSocket boundary into executor-side logging.
**Implementation notes:** Include `request_id` in WebSocket hint messages. Executor extracts it and attaches to its logger context. For occurrences created by the tick loop (not an API request), generate a `tick_id` per tick cycle as the correlation root.

### Anti-Features

#### F-LOG-X1: Log Storage/Aggregation in the Scheduler
**What:** Scheduler stores executor-side logs.
**Why NOT build:** Log aggregation is an infrastructure concern. Executors emit logs to their own pipelines. The scheduler should not be a log collector.

---

## 8. Job/Run History API

### Table Stakes

#### F-HIST-1: List Jobs with Filtering
**What:** REST API endpoint `GET /tenants/{tenant_id}/jobs` with query parameters for filtering by schedule_id, state, handler_ref, and time range (created_after, created_before).
**Complexity:** Low-Medium
**Dependencies on v1.0:** `repository/job.go` already has job queries. Need a new list endpoint with filter parameters. `api/response/pagination.go` already has pagination envelope.
**Why table stakes:** Operators must answer "what jobs ran for this schedule in the last 24 hours?" This is the most basic operational query.
**Implementation notes:** Cursor-based pagination using job_id (ULID, naturally sortable by time). Default page size 50, max 200. Filters applied as WHERE clauses with parameterized queries. Index: `(tenant_id, schedule_id, created_at)`.

#### F-HIST-2: List Runs with Filtering
**What:** REST API endpoint `GET /tenants/{tenant_id}/jobs/{job_id}/runs` returning all execution attempts for a job, plus `GET /tenants/{tenant_id}/runs` for cross-job run listing with filtering by state, time range, result_code.
**Complexity:** Low-Medium
**Dependencies on v1.0:** `repository/run.go` has `ListByJobID`. Need broader query capabilities.
**Why table stakes:** "How many times did this job retry? What were the errors?" is fundamental debugging information.
**Implementation notes:** Cursor-based pagination on run_id. Include duration (ended_at - started_at) as a computed field in the response. Filters: state, result_code, time range.

#### F-HIST-3: Job Detail with Full Run History
**What:** `GET /tenants/{tenant_id}/jobs/{job_id}` returns the job with its full run history (all attempts), current state, and dead-letter entry if applicable.
**Complexity:** Low
**Dependencies on v1.0:** `RunStore.ListByJobID` and `DeadLetterStore` already exist. Just need a composite endpoint.
**Why table stakes:** Single-request view of a job's full lifecycle. Operators should not need multiple API calls to understand what happened to a job.
**Implementation notes:** Join query or two queries: job + its runs. Include dead_letter entry if job state is `dead_lettered`. Response includes `attempts_count`, `last_error`, `total_duration`.

### Differentiators

#### F-HIST-4: Schedule Execution Summary
**What:** `GET /tenants/{tenant_id}/schedules/{schedule_id}/summary` returning aggregate stats: total jobs, success rate, average duration, retry rate, last N executions. Useful for dashboard widgets.
**Complexity:** Medium
**Dependencies on v1.0:** Aggregation queries over jobs and runs tables.
**Why differentiating:** Most schedulers require users to compute aggregates themselves. A pre-computed summary endpoint reduces client complexity and enables at-a-glance health checks per schedule.
**Implementation notes:** Can be computed on-demand (aggregate query) for small datasets or pre-computed/cached for large ones. Start with on-demand; add caching if performance requires it.

### Anti-Features

#### F-HIST-X1: Full-Text Search Over Job Payloads
**What:** Search job history by payload content.
**Why NOT build:** Payloads are opaque JSON. Full-text search requires indexing arbitrary JSON, which is expensive and encourages coupling between the scheduler and application data. Filter by structured fields (schedule_id, handler_ref, state, time) instead.

---

## 9. Data Retention with TTL

### Table Stakes

#### F-RET-1: TTL for Completed Jobs and Runs
**What:** Configurable retention period for terminal-state jobs (succeeded, failed, dead_lettered, cancelled, timed_out) and their associated runs. Default: 30 days. After TTL, rows are deleted.
**Complexity:** Medium
**Dependencies on v1.0:** `jobs` and `runs` tables already exist. Need a cleanup mechanism.
**Why table stakes:** Without retention, these tables grow unboundedly. At ~1000 QPS, that is ~86M jobs/day. Storage costs and query performance degrade rapidly.
**Implementation notes:** Two approaches considered:

**Approach 1 -- Scheduled DELETE (simpler, recommended for v1.1):**
Background goroutine runs hourly: `DELETE FROM runs WHERE state IN ('completed','aborted','timed_out') AND created_at < now() - interval '$1 days' LIMIT 10000`. Batch deletes to avoid long-running transactions. Repeat until no rows affected. Same for jobs table (delete jobs only after their runs are deleted).

**Approach 2 -- Table partitioning with pg_partman (better at scale, consider for v1.2):**
Partition jobs and runs by `created_at` (daily or weekly partitions). Drop old partitions instead of deleting rows. Instant, no bloat, no vacuum. But requires schema migration and pg_partman extension. Defer to v1.2 when data volumes justify the operational complexity.

#### F-RET-2: Dead-Letter Archival
**What:** Dead-letter entries have a separate, longer retention period (default: 90 days) since they contain debugging information that operators may need weeks after the event.
**Complexity:** Low
**Dependencies on v1.0:** `dead_letters` table exists. `DispatcherConfig.DeadLetterRetentionDays` already defaults to 30.
**Why table stakes:** Dead letters are the last line of defense for debugging. Deleting them too early loses critical incident data. But keeping them forever wastes storage.
**Implementation notes:** Same scheduled DELETE approach as F-RET-1 but with a longer TTL. Configurable: `retention.dead_letter_days` in config.toml.

#### F-RET-3: Audit Log Retention
**What:** Audit log entries retained for a configurable period (default: 365 days). Separate from job/run retention because audit logs serve compliance purposes.
**Complexity:** Low
**Dependencies on v1.0:** Audit log table exists via `repository/audit.go`.
**Why table stakes:** Audit logs grow linearly with schedule mutations. Even though mutation rate is much lower than job creation rate, long retention (1 year) means the table still grows meaningfully.
**Implementation notes:** Same scheduled DELETE pattern. Separate config: `retention.audit_log_days`. Consider: for compliance, some organizations may want "never delete." Support `retention.audit_log_days = 0` meaning "retain forever."

### Differentiators

#### F-RET-4: Configurable Per-Tenant Retention
**What:** Tenants can have different retention periods via their config JSONB. Premium tenants might want 90-day job history; free tenants get 7 days.
**Complexity:** Medium
**Dependencies on v1.0:** Tenant config JSONB already supports extensible fields.
**Why differentiating:** No compared scheduler offers per-tenant retention differentiation. Enables storage cost optimization and SLA differentiation.
**Implementation notes:** Add `retention_days` to `TenantQuotaConfig`. Cleanup query: `DELETE FROM jobs WHERE tenant_id = $1 AND state IN (...) AND created_at < now() - interval '$2 days'`. Run per-tenant cleanup in the background goroutine.

### Anti-Features

#### F-RET-X1: Archival to External Storage (S3/GCS)
**What:** Move old data to object storage instead of deleting.
**Why NOT build (v1.1):** Adds infrastructure dependency and query complexity (need to search across hot/cold tiers). If needed, can be implemented by users who export data before it hits TTL. Delete is simpler and sufficient for most use cases.

---

## Feature Dependencies (v1.1 Only)

```
Time Wheel:
  F-TW-1 (Memory Wheel) --> F-TW-3 (Promotion)
  F-TW-2 (DB Buckets) ----> F-TW-3 (Promotion)
  F-TW-3 (Promotion) -----> F-TW-4 (Reconcile on Rebalance)
  F-TW-5 (Tunable Window) - standalone config

WebSocket Dispatch:
  F-WS-1 (Connections) ---> F-WS-2 (Push Hints)
  F-WS-1 (Connections) ---> F-WS-3 (Pull Claim)
  F-WS-1 (Connections) ---> F-WS-4 (Reconnect/Fallback)
  F-WS-2 + F-WS-3 --------> F-WS-5 (Connection Registry)

DAG Resolution:
  F-DAG-1 (State Tracking) -> F-DAG-2 (Propagation)
  F-DAG-2 ----------------> F-DAG-3 (All Gate)
  F-DAG-2 ----------------> F-DAG-4 (Any Gate)
  F-DAG-2 ----------------> F-DAG-5 (Threshold Gate)
  F-DAG-1 ----------------> F-DAG-6 (Timeout)

Backpressure:
  F-BP-1 (Executor Admission) - standalone (extend v1.0)
  F-BP-2 (Tenant Enforcement) - standalone (extend v1.0)
  F-BP-3 (Materializer BP) ---> F-BP-4 (Per-Tenant Override)
  F-WS-1 + F-WS-5 -----------> F-BP-5 (BP Signaling)

Control Plane:
  F-WS-1 (Connections) -------> F-CP-1 (Pause/Resume)
  F-WS-1 (Connections) -------> F-CP-2 (Drain)
  F-CP-2 + F-TW-4 ------------> F-CP-3 (Rebalance)
  F-WS-1 + Tenant Quotas -----> F-CP-4 (Throttle)
  All commands ----------------> F-CP-5 (Idempotency)

Observability:
  All features ----------------> F-OBS-1 through F-OBS-8 (metrics at each instrumentation point)

History API:
  Jobs/Runs tables ------------> F-HIST-1, F-HIST-2, F-HIST-3
  Aggregation -----------------> F-HIST-4

Retention:
  F-HIST-1 (Job listing) -----> F-RET-1 (TTL, ensures old data is cleaned)
  Dead letters ----------------> F-RET-2
  Audit log -------------------> F-RET-3
```

---

## Cross-Feature Dependencies on Time Wheel

The time wheel is the foundational change. Most other v1.1 features either:
1. **Replace** parts of the current materializer loop (WebSocket dispatch replaces direct Dispatch call)
2. **Extend** the materialization path (DAG resolution adds a gating step, backpressure adds a throttle step)
3. **Observe** the runtime (metrics, logging, history)
4. **Control** the runtime (control plane commands)

This means **Time Wheel and WebSocket must be built first**. Everything else layers on top.

---

## MVP Recommendation for v1.1

### Must-Have (ship or the milestone is incomplete):
1. **F-TW-1 through F-TW-4** -- Two-tier time wheel with promotion and reconciliation
2. **F-WS-1 through F-WS-4** -- WebSocket dispatch with push-hint/pull-claim and fallback
3. **F-DAG-1 through F-DAG-3** -- Runtime dependency resolution with "all" gate
4. **F-BP-1 through F-BP-3** -- Backpressure at executor, tenant, and materializer levels
5. **F-CP-1, F-CP-2** -- Pause/resume and drain commands
6. **F-OBS-1 through F-OBS-5, F-OBS-7** -- Core metrics with Prometheus endpoint
7. **F-LOG-1 through F-LOG-3** -- Structured logging with correlation
8. **F-HIST-1 through F-HIST-3** -- Job/run history with filtering
9. **F-RET-1 through F-RET-3** -- TTL retention for jobs, dead letters, audit logs

### Should-Have (ship if time permits, high value):
- **F-DAG-4, F-DAG-5** -- Any/threshold gates
- **F-DAG-6** -- Dependency timeouts
- **F-CP-3** -- Rebalance command
- **F-CP-5** -- Command idempotency
- **F-WS-5** -- Connection registry with health tracking
- **F-OBS-6, F-OBS-8** -- Backpressure metrics and queue depth gauge

### Defer to v1.2:
- **F-TW-5** -- Tunable promotion window (use fixed default for now)
- **F-BP-4, F-BP-5** -- Per-tenant saturation override and WS backpressure signaling
- **F-CP-4** -- Throttle command
- **F-HIST-4** -- Schedule execution summary
- **F-RET-4** -- Per-tenant retention
- **F-OBS-X2** -- Distributed tracing (OpenTelemetry)
- Table partitioning with pg_partman for retention

---

## Sources

- [taskwheel: Hierarchical Timing Wheel for Go](https://github.com/ankur-anand/taskwheel)
- [RussellLuo/timingwheel: Golang Hierarchical Timing Wheels](https://github.com/RussellLuo/timingwheel)
- [Hashed and Hierarchical Timing Wheels (Varghese & Lauck)](https://www.cs.columbia.edu/~nahum/w6998/papers/sosp87-timing-wheels.pdf)
- [Ratas: A Hierarchical Timer Wheel](https://www.snellman.net/blog/archive/2016-07-27-ratas-hierarchical-timer-wheel/)
- [In-Depth Analysis of the Timing Wheel Scheduling Algorithm](https://www.oreateai.com/blog/indepth-analysis-of-the-timing-wheel-scheduling-algorithm/d038d1a90b316327501cb38428f066a9)
- [coder/websocket: Minimal and Idiomatic WebSocket Library for Go](https://github.com/coder/websocket)
- [gorilla/websocket: Fast, Well-Tested WebSocket for Go](https://github.com/gorilla/websocket)
- [Airflow Trigger Rules (Astronomer Docs)](https://www.astronomer.io/docs/learn/airflow-trigger-rules)
- [Understanding Trigger Rules in Apache Airflow (Damavis)](https://blog.damavis.com/en/trigger-rules-in-apache-airflow/)
- [AWS: Avoiding Insurmountable Queue Backlogs](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/)
- [Effective Backpressure Handling in Distributed Systems](https://dev.to/devcorner/effective-backpressure-handling-in-distributed-systems-techniques-implementations-and-workflows-16lm)
- [Time-Based Retention Strategies in Postgres (Sequin)](https://blog.sequinstream.com/time-based-retention-strategies-in-postgres/)
- [Auto-Archiving and Data Retention with pg_partman (Crunchy Data)](https://www.crunchydata.com/blog/auto-archiving-and-data-retention-management-in-postgres-with-pg_partman)
- [Data Archiving and Retention in PostgreSQL (Data Egret)](https://dataegret.com/2025/05/data-archiving-and-retention-in-postgresql-best-practices-for-large-datasets/)
- [Prometheus Go Client Library](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus)
- [Instrumenting a Go Application for Prometheus](https://prometheus.io/docs/guides/go-application/)
- [Logging in Go with Slog (Dash0 Guide)](https://www.dash0.com/guides/logging-in-go-with-slog)
- [Structured Logging with slog (Go Blog)](https://go.dev/blog/slog)
- [REST API Pagination Best Practices (Merge)](https://www.merge.dev/blog/api-pagination-best-practices)
- [LinkedIn Cruise Control REST APIs (Control Plane Patterns)](https://github.com/linkedin/cruise-control/wiki/REST-APIs)
- [Temporal Schedules Documentation](https://docs.temporal.io/evaluate/development-production-features/schedules)

---

*Research completed: 2026-02-24*
*Focus: v1.1 Runtime Engine features only (not full project)*
