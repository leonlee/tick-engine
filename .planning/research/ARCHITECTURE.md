# Architecture Research: Distributed Scheduling Systems

**Research Date:** 2026-02-21
**Dimension:** Architecture
**Project:** Tick Engine -- Distributed Scheduling System (Go / PostgreSQL / WebSocket)

---

## 1. How Distributed Scheduling Systems Are Typically Structured

Distributed scheduling systems decompose into three broad concerns: **definition management** (what to run and when), **timing and dispatch** (materializing work at the right moment and routing it), and **execution** (actually running the work and reporting results). The industry pattern is to split these into independently scalable service roles connected through a durable store that acts as the single source of truth.

The canonical architecture found in systems like Uber Cherami/Cadence, Airflow, Temporal, and purpose-built internal schedulers at companies like Pinterest (Pinot scheduler), LinkedIn (Azkaban), and Stripe (internal job systems) separates into:

1. **Control Plane** -- Handles CRUD, validation, policy enforcement, and audit. Stateless and horizontally scalable behind a load balancer.
2. **Data Plane** -- Owns the hot path: occurrence materialization, time-indexed dispatch, partition ownership, lease management. Stateful per-partition but horizontally scalable by adding partitions.
3. **Execution Layer** -- Pulls work, executes handlers, reports results. Decoupled from scheduling logic; scales independently based on workload.
4. **Persistence Layer** -- The durable store (PostgreSQL in this case) that is the authoritative source of truth for all state.

---

## 2. Control Plane vs. Data Plane Separation

### 2.1 Why Separate

The fundamental reason to separate control plane from data plane is **independent scaling and failure isolation**. The control plane handles bursty, human-driven CRUD operations (schedule creation, updates, DAG validation). The data plane handles sustained, machine-driven timing operations (materialization loops, lease renewal, dispatch). Their load profiles, latency requirements, and failure domains are fundamentally different.

| Characteristic | Control Plane (Manager) | Data Plane (Scheduler) |
|---|---|---|
| Traffic pattern | Bursty, human-driven | Sustained, clock-driven |
| Scaling axis | Request concurrency | Partition count |
| State | Stateless (reads/writes DB) | Stateful per-partition (memory wheel) |
| Failure blast radius | API unavailable, no new schedules | Missed ticks, delayed dispatch |
| Latency target | p99 < 200ms for CRUD | p99 < 1s for fire-time accuracy |
| Recovery model | Restart behind LB | Lease expiry + partition reassignment |

### 2.2 Control Plane Responsibilities (Manager)

- Schedule CRUD with optimistic version checks (compare `version` column on update)
- Definition validation: cron syntax, timezone, handler reference existence
- DAG validation: cycle detection on dependency creation/update (topological sort)
- Quota enforcement: per-tenant schedule count, job rate limits
- Audit logging: immutable append-only log of all definition changes
- Policy management: retry policies, misfire policies, resource policies

### 2.3 Data Plane Responsibilities (Scheduler Workers)

- Partition lease acquisition and renewal with fencing tokens
- Occurrence materialization loop: scan `schedule_states.next_fire_time`, compute occurrences deterministically
- Misfire policy application during materialization
- Time wheel management: promote DB buckets into memory, tick through slots
- Job dispatch coordination: push hints to executors, manage job queue state
- Backpressure detection and tenant quota enforcement during materialization

### 2.4 Communication Between Planes

The control plane and data plane communicate **indirectly through the database**. When the manager creates or updates a schedule, it writes to `schedule_definitions` and `schedule_states`. The scheduler workers poll `schedule_states` by `next_fire_time`. This decoupling means:

- Manager outages do not affect in-flight scheduling (existing schedules keep firing)
- Scheduler outages do not affect schedule management (users can still create/update)
- No direct RPC coupling between the two services

For latency-sensitive notifications (e.g., "a schedule was just created, materialize immediately"), an optional **change notification channel** can push a lightweight signal from manager to scheduler. But the poll path remains authoritative -- the signal is a performance optimization, not a correctness requirement.

### 2.5 Build Order Implication

**Control plane first.** The manager is simpler, has no timing-critical state, and produces the data that the scheduler consumes. Building the manager first establishes the schema, API contracts, and validation logic that the data plane depends on.

---

## 3. Partition-Based Ownership

### 3.1 Why Partition

At 1000 QPS per node with horizontal scale-out, a single-writer model bottlenecks on a single scheduler's materialization throughput. Partitioning divides the schedule space so multiple scheduler workers can operate concurrently without coordination on the hot path.

### 3.2 Partition Key Design

The partition key determines which scheduler worker owns which subset of schedules. For Tick Engine:

```
partition_id = hash(tenant_id, schedule_id) % partition_count
```

Or for explicit partition grouping:

```
partition_id = hash(tenant_id, partition_key) % partition_count
```

**Why hash-based:** Uniform distribution across workers. No hot partitions from a single large tenant (assuming reasonable schedule counts per tenant). Deterministic -- any node can compute the partition for any schedule without coordination.

**Partition count:** Fixed at deploy time (e.g., 256 or 1024). More partitions means finer-grained rebalancing but more lease overhead. A good starting point is 4-8x the expected maximum scheduler node count.

### 3.3 Ownership Model

Each partition is owned by exactly one scheduler worker at any time. Ownership is tracked in the `leases` table:

```sql
-- Only one holder per partition at a time
CREATE TABLE leases (
    lease_id        UUID PRIMARY KEY,
    resource_type   TEXT NOT NULL,         -- 'partition' or 'job'
    resource_id     TEXT NOT NULL,         -- partition_id or job_id
    holder          TEXT NOT NULL,         -- worker_id
    fencing_token   BIGINT NOT NULL,       -- monotonically increasing
    expires_at      TIMESTAMPTZ NOT NULL,
    renewed_at      TIMESTAMPTZ NOT NULL,
    UNIQUE (resource_type, resource_id)
);
```

### 3.4 Partition Assignment Strategies

**Strategy 1: Self-service claim (simplest, recommended for v1)**
- Each scheduler worker scans for unowned or expired partitions and claims them
- Uses `INSERT ... ON CONFLICT` or `UPDATE ... WHERE expires_at < now()` for atomic acquisition
- No central coordinator needed
- Drawback: imperfect load distribution (some workers may grab more partitions)

**Strategy 2: External coordinator**
- A lightweight coordinator (or leader-elected worker) assigns partitions to workers based on liveness
- Better load distribution but added complexity
- Drawback: coordinator is a SPOF (needs its own HA)

**Strategy 3: Consistent hashing ring**
- Workers join a ring; partitions map to ring positions
- Adding/removing workers only affects adjacent partitions
- Drawback: more complex, requires ring state dissemination

For Tick Engine v1, **self-service claim** is the right starting point. The partition count is fixed, workers compete for unclaimed partitions on startup, and lease expiry handles worker failures.

### 3.5 Per-Partition State Isolation

Each partition owns its own:
- Memory time wheel (no cross-partition sharing)
- Materialization cursor (`last_materialized_time` per schedule within the partition)
- Job queue subset (jobs with matching `partition_key`)
- Promotion window state

This isolation means **rebalancing a partition is self-contained**: the new owner rebuilds only that partition's wheel from DB, with no coordination with other partitions.

### 3.6 Build Order Implication

**Partition ownership and leasing are foundational.** They must be built before the time wheel or materialization loop, because every hot-path operation is scoped to "the partitions I own." Build the lease table and acquisition logic first, then layer materialization on top.

---

## 4. Time Wheel Indexing

### 4.1 The Two-Tier Design

The time wheel is a performance optimization that avoids expensive DB range scans on every tick. It has two tiers:

**Tier 1 (DB time buckets):** The durable, authoritative index. Occurrences are stored with a `bucket_key` derived from their `scheduled_time`, truncated to minute granularity:

```
bucket_key = floor(scheduled_time / 60s)
```

This enables efficient batch loading: "give me all occurrences in the next 5 minutes" becomes a simple range query on `bucket_key`.

**Tier 0 (Memory time wheel):** An in-process circular buffer with 1-second resolution. Each slot holds a list of occurrences due at that second. The wheel has `promotion_window` seconds of slots (e.g., 300 slots for a 5-minute lookahead).

```
                         +---+---+---+---+---+---+---+
Memory wheel (1s slots): | 0 | 1 | 2 | 3 | 4 | 5 |...|
                         +---+---+---+---+---+---+---+
                           ^
                           current_tick (advances every second)
```

### 4.2 Promotion Loop

The promotion loop runs periodically (e.g., every 30 seconds) and loads upcoming DB buckets into the memory wheel:

1. Query `occurrences WHERE bucket_key BETWEEN current_bucket AND current_bucket + promotion_window AND state = 'due' AND partition_id IN (my_partitions)`
2. For each occurrence, compute its slot in the memory wheel: `slot = scheduled_time_epoch % wheel_size`
3. Insert into slot if not already present (dedupe by `dedupe_key`)
4. Track the `last_promoted_bucket` to avoid re-scanning

### 4.3 Tick and Dispatch

Every second, the scheduler:

1. Advances `current_tick` by 1
2. Reads all occurrences in the current slot
3. For each occurrence:
   a. Verify it is still `due` in the DB (guards against concurrent cancellation)
   b. Materialize into a job (insert into `jobs` table with `state = 'queued'`)
   c. Update occurrence state to `materialized`
   d. Send push hint to connected executors

### 4.4 Why Not Just Scan the DB Every Second?

At 1000 QPS with 1-second ticks, a DB scan every second would:
- Execute a range query against potentially millions of rows
- Compete with materialization writes and job lease operations for DB connections
- Create unpredictable latency spikes under load

The memory wheel converts this to O(1) per-tick lookups with periodic batch DB reads. The promotion loop amortizes DB access over many ticks.

### 4.5 Reconciliation on Restart or Rebalance

When a scheduler worker starts (or acquires a new partition):

1. Load all `due` occurrences for the partition from `now - grace_window` to `now + promotion_window`
2. Populate the memory wheel from these occurrences
3. Apply misfire policy to any occurrences that are past due
4. Begin normal tick processing

This is the "DB reload + reconcile" pattern: the memory wheel is always rebuildable from DB state.

### 4.6 Build Order Implication

The time wheel is a performance optimization on top of the DB-backed occurrence store. **Build the DB-backed occurrence materialization loop first** (simple poll every N seconds, scan `next_fire_time`). Then add the memory wheel as an optimization when the polling approach hits performance limits. This reduces initial complexity and validates the correctness of materialization logic before adding the caching layer.

---

## 5. Lease Management

### 5.1 Lease Lifecycle

```
[unowned] --acquire--> [held] --renew--> [held] --expire--> [unowned]
                          |                                      ^
                          +--release (voluntary)-----------------+
```

### 5.2 Acquisition

Atomic compare-and-swap on the lease row. A worker can only acquire a lease if it is unowned or expired:

```sql
INSERT INTO leases (lease_id, resource_type, resource_id, holder, fencing_token, expires_at, renewed_at)
VALUES ($1, 'partition', $2, $3, 1, now() + interval '30 seconds', now())
ON CONFLICT (resource_type, resource_id) DO UPDATE
SET holder = EXCLUDED.holder,
    fencing_token = leases.fencing_token + 1,
    expires_at = EXCLUDED.expires_at,
    renewed_at = EXCLUDED.renewed_at
WHERE leases.expires_at < now();
```

The `fencing_token` increments monotonically on every acquisition. This token is passed with every DB write that the lease holder performs, and the write is rejected if the token does not match the current lease. This prevents a stale holder (who thinks it still owns the partition) from writing after a new holder has taken over.

### 5.3 Renewal

The holder renews the lease before it expires, typically at `ttl / 3` intervals (e.g., every 10 seconds for a 30-second TTL):

```sql
UPDATE leases
SET expires_at = now() + interval '30 seconds',
    renewed_at = now()
WHERE resource_type = 'partition'
  AND resource_id = $1
  AND holder = $2
  AND fencing_token = $3;
```

If the update affects 0 rows, the holder has lost the lease (expired, or stolen by another worker). The holder must immediately stop processing for that partition.

### 5.4 Fencing Tokens

Fencing tokens are critical for preventing split-brain. When a worker writes to the DB on behalf of a partition (materializing occurrences, transitioning job states), it includes its fencing token. The DB enforces that the token matches the current lease holder:

```sql
-- Example: materialize an occurrence (fenced write)
UPDATE occurrences
SET state = 'materialized'
WHERE occurrence_id = $1
  AND partition_id = $2
  AND EXISTS (
    SELECT 1 FROM leases
    WHERE resource_type = 'partition'
      AND resource_id = $2
      AND holder = $3
      AND fencing_token = $4
      AND expires_at > now()
  );
```

### 5.5 TTL Tuning

| TTL | Renewal interval | Recovery time | Churn risk |
|-----|-----------------|---------------|------------|
| 10s | ~3s | 10s | High (network jitter causes flapping) |
| 30s | ~10s | 30s | Low (recommended starting point) |
| 60s | ~20s | 60s | Very low (but slow recovery) |

Start with 30s TTL and monitor `lease_churn_rate`. If churn exceeds a threshold (e.g., >5 rebalances/minute), increase TTL. If recovery time is unacceptable, decrease TTL.

### 5.6 Build Order Implication

**Lease management is a prerequisite for all partition-scoped operations.** It must be built and tested thoroughly (including split-brain scenarios) before building the materialization loop or time wheel. This is foundational infrastructure.

---

## 6. Push/Pull Dispatch Patterns

### 6.1 The Push-Hint / Pull-Claim Pattern

This is a hybrid dispatch pattern that combines the low-latency of push with the reliability of pull:

```
Scheduler                         Executor
    |                                 |
    |-- [push hint: "job X ready"] -->|  (best-effort, may be dropped)
    |                                 |
    |                                 |-- [pull: LeaseJobs(partition, limit)] -->|
    |                                 |                                          | DB
    |                                 |<-- [lease granted: job X] --------------|
    |                                 |
    |                                 |-- [execute job X] -->|
    |                                 |                       | Handler
    |                                 |<-- [result] ---------|
    |                                 |
    |                                 |-- [CompleteRun(job_id, result)] -------->| DB
```

### 6.2 Why Hybrid (Not Pure Push or Pure Pull)

**Pure push** (scheduler assigns jobs to executors) requires the scheduler to track executor state, load, and availability. It makes the scheduler a SPOF for dispatch and complicates rebalancing. If a hint is lost, the job is stuck.

**Pure pull** (executors poll the DB) works but has latency equal to the poll interval. At 1-second tick resolution, a 5-second poll interval adds up to 5 seconds of delay. Reducing poll interval increases DB load linearly.

**Hybrid** gets the best of both: hints reduce latency to near-zero for the common case, while the pull path ensures correctness and recovery. If a hint is lost (network blip, executor restart), the executor's periodic poll catches it.

### 6.3 Hint Content

Hints should be lightweight signals, not full job payloads:

```json
{
  "type": "job_available",
  "partition_key": "p-42",
  "queue": "default",
  "task_type": "order_cancel",
  "count": 3,
  "timestamp": "2026-02-21T10:00:01Z"
}
```

The executor uses this to decide whether to issue a `LeaseJobs` call. It does not use the hint as authoritative -- only the DB lease grants ownership.

### 6.4 Pull-Claim Mechanics

```sql
-- Executor claims up to N jobs from its partition
UPDATE jobs
SET state = 'leased',
    lease_holder = $1,
    lease_expires_at = now() + interval '60 seconds',
    updated_at = now()
WHERE job_id IN (
    SELECT job_id FROM jobs
    WHERE partition_key = $2
      AND state = 'queued'
      AND scheduled_time <= now()
    ORDER BY priority DESC, scheduled_time ASC
    LIMIT $3
    FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

Key elements:
- `FOR UPDATE SKIP LOCKED`: Avoids contention between concurrent executors pulling from the same partition
- `LIMIT`: Executors pull in batches (configurable `max_inflight`)
- `priority DESC, scheduled_time ASC`: Higher priority jobs first, then oldest first

### 6.5 Control Commands via Push Channel

The same WebSocket connection that delivers job hints also carries control commands:

- `pause_partition`: Stop materializing and dispatching for a partition
- `resume_partition`: Resume
- `drain_executor`: Stop leasing new jobs (graceful shutdown)
- `rebalance`: Trigger lease release and reassignment
- `throttle`: Temporarily reduce concurrency

Commands include `command_id` and `version` for idempotency. The executor acknowledges receipt. The durable store remains authoritative -- commands are persisted before being pushed.

### 6.6 Build Order Implication

**Pull-claim first, push hints second.** The pull path is the correctness path and must work without any push infrastructure. Build `LeaseJobs` and the executor pull loop first. Then add WebSocket hint delivery as a latency optimization. This means the system is fully functional (just slightly slower) before WebSocket infrastructure is in place.

---

## 7. WebSocket Connection Management

### 7.1 Connection Architecture

```
+-------------------+       WebSocket        +------------------+
| Scheduler Node A  |<======================>| Executor Pool 1  |
| (partitions 0-63) |   persistent, bi-dir   | (N instances)    |
+-------------------+                        +------------------+

+-------------------+       WebSocket        +------------------+
| Scheduler Node B  |<======================>| Executor Pool 2  |
| (partitions 64-127|   persistent, bi-dir   | (M instances)    |
+-------------------+                        +------------------+
```

Executors maintain persistent WebSocket connections to the scheduler node(s) that own the partitions they serve. If partition ownership changes (rebalance), executors reconnect to the new owner.

### 7.2 Connection Lifecycle

```
[disconnected]
      |
      v
[connecting] --success--> [connected] --heartbeat--> [connected]
      |                       |
      |                       +--missed heartbeats--> [stale] --reconnect--> [connecting]
      |                       |
      |                       +--server close------> [disconnected] --backoff--> [connecting]
      |
      +--failure--> [backoff] --retry--> [connecting]
```

### 7.3 Key Design Decisions

**Heartbeat interval:** 15-30 seconds. Executors send pings; server responds with pongs. If 3 consecutive heartbeats are missed, the connection is considered stale and torn down.

**Reconnect with backoff:** Exponential backoff starting at 1s, capped at 30s, with jitter. On reconnect, executor immediately issues a `LeaseJobs` poll to catch up on any missed hints.

**Connection multiplexing:** Each executor maintains one WebSocket connection per scheduler node it communicates with (not one per partition). Messages are tagged with partition metadata.

**Authentication:** Connections are authenticated on establishment (e.g., mTLS or token in upgrade request). All messages on an established connection inherit the authenticated identity.

**Graceful drain:** Before shutting down, the scheduler sends a `drain` command on each connection, giving executors time to finish in-flight jobs before reconnecting to a different scheduler.

### 7.4 Message Protocol

A simple JSON-over-WebSocket protocol with typed messages:

```json
// Scheduler -> Executor: job hint
{"type": "hint", "partition": "p-42", "queue": "default", "count": 5}

// Scheduler -> Executor: control command
{"type": "command", "command_id": "cmd-1", "action": "drain", "ttl": 60}

// Executor -> Scheduler: command ack
{"type": "ack", "command_id": "cmd-1"}

// Executor -> Scheduler: heartbeat
{"type": "heartbeat", "executor_id": "exec-7", "inflight": 12, "capacity": 50}

// Scheduler -> Executor: heartbeat response
{"type": "heartbeat_ack", "timestamp": "2026-02-21T10:00:01Z"}
```

### 7.5 Connection Registry

The scheduler maintains an in-memory registry of connected executors:

```go
type ConnectionRegistry struct {
    mu          sync.RWMutex
    connections map[string]*ExecutorConn  // executor_id -> connection
    partitions  map[string][]string       // partition_id -> executor_ids
}
```

When a job is ready for dispatch, the scheduler looks up which executors are connected for the relevant partition and sends hints to them. If no executors are connected, the job sits in `queued` state until an executor polls for it.

### 7.6 Build Order Implication

**WebSocket is the last layer of dispatch infrastructure.** The system must work with pure pull (DB polling) first. WebSocket adds hint delivery and control commands as optimizations. Build in this order: (1) executor pull loop, (2) WebSocket connection management, (3) hint broadcasting, (4) control commands.

---

## 8. PostgreSQL Schema Design for High-Throughput Scheduling

### 8.1 Design Principles

1. **Partition-aware indexing:** Every high-volume table includes `partition_key` (or a derivable partition column) in its primary access paths.
2. **Time-bucketed access:** Occurrences and jobs are accessed by time ranges; indexes must support efficient range scans.
3. **Compare-and-swap state transitions:** All state changes use conditional updates (`WHERE state = $old_state AND lease_holder = $holder`).
4. **Unique constraints for idempotency:** Dedupe keys and idempotency keys are unique constraints, not application-level checks.
5. **Minimal write amplification:** Separate mutable state from immutable definitions.

### 8.2 Core Tables

#### tenants
```sql
CREATE TABLE tenants (
    tenant_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'active',  -- active, suspended
    max_schedules   INT NOT NULL DEFAULT 1000,
    max_jobs_per_min INT NOT NULL DEFAULT 10000,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

#### schedule_definitions (immutable/versioned)
```sql
CREATE TABLE schedule_definitions (
    schedule_id     UUID NOT NULL,
    tenant_id       UUID NOT NULL REFERENCES tenants(tenant_id),
    version         INT NOT NULL DEFAULT 1,
    type            TEXT NOT NULL,  -- one_time, cron, interval
    cron_expr       TEXT,
    interval_ms     BIGINT,
    timezone        TEXT NOT NULL DEFAULT 'UTC',
    start_at        TIMESTAMPTZ,
    end_at          TIMESTAMPTZ,
    misfire_policy  TEXT NOT NULL DEFAULT 'skip',
    handler_ref     TEXT NOT NULL,
    payload_template JSONB,
    idempotency_key_tpl TEXT,
    partition_key   TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (schedule_id, version)
);

CREATE INDEX idx_sched_def_tenant ON schedule_definitions (tenant_id, schedule_id);
```

#### schedule_states (mutable, one row per schedule)
```sql
CREATE TABLE schedule_states (
    schedule_id             UUID PRIMARY KEY,
    tenant_id               UUID NOT NULL,
    partition_id            INT NOT NULL,  -- computed: hash(tenant_id, partition_key) % N
    status                  TEXT NOT NULL DEFAULT 'active',
    current_version         INT NOT NULL DEFAULT 1,
    last_fire_time          TIMESTAMPTZ,
    next_fire_time          TIMESTAMPTZ,
    last_materialized_time  TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Primary scan index for scheduler workers: "what's due for my partitions?"
CREATE INDEX idx_sched_state_fire
    ON schedule_states (partition_id, next_fire_time)
    WHERE status = 'active';

CREATE INDEX idx_sched_state_tenant
    ON schedule_states (tenant_id, status);
```

#### occurrences (time-bucketed)
```sql
CREATE TABLE occurrences (
    occurrence_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    schedule_id     UUID NOT NULL,
    tenant_id       UUID NOT NULL,
    partition_id    INT NOT NULL,
    scheduled_time  TIMESTAMPTZ NOT NULL,
    bucket_key      BIGINT NOT NULL,  -- floor(epoch / 60) for minute buckets
    generation      INT NOT NULL DEFAULT 1,
    state           TEXT NOT NULL DEFAULT 'due',  -- due, materialized, skipped
    dedupe_key      TEXT NOT NULL,  -- '{schedule_id}:{epoch_seconds}:{generation}'
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dedupe_key)
);

-- Promotion query: load upcoming buckets for a partition
CREATE INDEX idx_occ_promotion
    ON occurrences (partition_id, bucket_key, state)
    WHERE state = 'due';

-- Schedule-scoped lookup
CREATE INDEX idx_occ_schedule
    ON occurrences (schedule_id, scheduled_time);
```

#### jobs (the hot table)
```sql
CREATE TABLE jobs (
    job_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    schedule_id     UUID NOT NULL,
    occurrence_id   UUID NOT NULL,
    partition_key   TEXT NOT NULL,
    partition_id    INT NOT NULL,
    scheduled_time  TIMESTAMPTZ NOT NULL,
    priority        INT NOT NULL DEFAULT 0,
    state           TEXT NOT NULL DEFAULT 'queued',
    payload         JSONB,
    timeout_ms      INT NOT NULL DEFAULT 30000,
    idempotency_key TEXT NOT NULL,
    lease_holder    TEXT,
    lease_expires_at TIMESTAMPTZ,
    fencing_token   BIGINT,
    retry_count     INT NOT NULL DEFAULT 0,
    max_retries     INT NOT NULL DEFAULT 3,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (idempotency_key)
);

-- Executor pull query: "give me queued jobs for my partition"
CREATE INDEX idx_jobs_dispatch
    ON jobs (partition_id, state, priority DESC, scheduled_time)
    WHERE state = 'queued';

-- Lease expiry scan: find jobs with expired leases (recovery)
CREATE INDEX idx_jobs_lease_expiry
    ON jobs (lease_expires_at)
    WHERE state = 'leased' AND lease_expires_at IS NOT NULL;

-- Tenant-scoped queries
CREATE INDEX idx_jobs_tenant_state
    ON jobs (tenant_id, state, scheduled_time);
```

#### runs
```sql
CREATE TABLE runs (
    run_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(job_id),
    tenant_id       UUID NOT NULL,
    attempt         INT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'started',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at        TIMESTAMPTZ,
    result_code     TEXT,
    error           TEXT,
    retry_at        TIMESTAMPTZ,
    UNIQUE (job_id, attempt)
);

CREATE INDEX idx_runs_retry
    ON runs (tenant_id, retry_at)
    WHERE retry_at IS NOT NULL AND state = 'timeout';
```

#### leases
```sql
CREATE TABLE leases (
    lease_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    resource_type   TEXT NOT NULL,
    resource_id     TEXT NOT NULL,
    holder          TEXT NOT NULL,
    fencing_token   BIGINT NOT NULL DEFAULT 1,
    expires_at      TIMESTAMPTZ NOT NULL,
    renewed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (resource_type, resource_id)
);

CREATE INDEX idx_leases_expiry
    ON leases (expires_at)
    WHERE expires_at > now();

CREATE INDEX idx_leases_holder
    ON leases (holder);
```

#### dependencies and dependency_states
```sql
CREATE TABLE dependencies (
    dependency_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    from_ref_type   TEXT NOT NULL,  -- 'schedule' or 'job'
    from_ref_id     UUID NOT NULL,
    to_ref_type     TEXT NOT NULL,
    to_ref_id       UUID NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'all',  -- all, any, threshold
    threshold       INT,
    timeout_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_deps_downstream
    ON dependencies (tenant_id, from_ref_id, from_ref_type);

CREATE INDEX idx_deps_upstream
    ON dependencies (tenant_id, to_ref_id, to_ref_type);

CREATE TABLE dependency_states (
    dependency_state_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID NOT NULL,
    to_job_id           UUID NOT NULL,
    dependency_id       UUID NOT NULL,
    state               TEXT NOT NULL DEFAULT 'pending',
    resolved_at         TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_depstate_job
    ON dependency_states (to_job_id, state);
```

#### dead_letters and audit_logs
```sql
CREATE TABLE dead_letters (
    dead_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL,
    job_id      UUID NOT NULL,
    final_error TEXT,
    final_state TEXT,
    payload     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_dead_tenant
    ON dead_letters (tenant_id, created_at DESC);

CREATE TABLE audit_logs (
    audit_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id   UUID NOT NULL,
    action      TEXT NOT NULL,
    actor       TEXT,
    details     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_audit_tenant
    ON audit_logs (tenant_id, created_at DESC);

CREATE INDEX idx_audit_entity
    ON audit_logs (entity_type, entity_id, created_at DESC);
```

### 8.3 PostgreSQL-Specific Optimizations

**Partial indexes:** Every high-volume index uses `WHERE state = 'queued'` or `WHERE state = 'due'` to keep index size small. As jobs complete, they leave the partial index automatically.

**SKIP LOCKED:** The `FOR UPDATE SKIP LOCKED` pattern is critical for the job dispatch query. Without it, concurrent executors contend on the same rows. With it, each executor skips rows locked by others and grabs the next available batch.

**Table partitioning (PostgreSQL native):** For the `jobs` and `occurrences` tables at very high volume, consider PostgreSQL declarative partitioning by `partition_id` or by time range (`created_at`). This keeps per-partition table scans fast and enables efficient data retention (drop old partitions).

```sql
-- Example: range partition jobs by month for retention
CREATE TABLE jobs (
    ...
) PARTITION BY RANGE (created_at);

CREATE TABLE jobs_2026_02 PARTITION OF jobs
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
```

**Connection pooling:** Use PgBouncer or pgx pool (Go) with per-service connection limits. Scheduler workers need a small pool (5-10 connections per worker) for lease renewal and materialization. Executors need a larger pool scaled to `max_inflight` concurrent jobs.

**Advisory locks:** For lightweight coordination (e.g., singleton cron-like operations), PostgreSQL advisory locks (`pg_advisory_lock`) can supplement the lease table.

### 8.4 Build Order Implication

**Schema first.** The database schema is the foundation everything depends on. Build and migrate the schema before any service code. The build order for tables:

1. `tenants` (no dependencies)
2. `schedule_definitions`, `schedule_states` (depend on tenants)
3. `leases` (no domain dependencies, needed by scheduler)
4. `occurrences` (depend on schedule_definitions)
5. `jobs`, `runs` (depend on occurrences)
6. `dependencies`, `dependency_states` (depend on jobs)
7. `dead_letters`, `audit_logs` (depend on jobs/schedules)

---

## 9. Component Boundaries Summary

```
+------------------------------------------------------------------+
|                        CONTROL PLANE                              |
|                                                                   |
|  +-------------------+    +------------------+    +-------------+ |
|  | Manager API       |    | DAG Validator    |    | Quota       | |
|  | (HTTP/REST)       |--->| (cycle detect)   |    | Enforcer    | |
|  | CRUD + validation |    +------------------+    +-------------+ |
|  +--------+----------+                                            |
|           |                                                       |
+-----------|-------------------------------------------------------+
            | writes definitions, states
            v
+------------------------------------------------------------------+
|                     PERSISTENCE LAYER                             |
|                                                                   |
|  PostgreSQL                                                       |
|  - schedule_definitions, schedule_states                          |
|  - occurrences, jobs, runs                                        |
|  - leases                                                         |
|  - dependencies, dependency_states                                |
|  - dead_letters, audit_logs                                       |
|                                                                   |
+------------------------------------------------------------------+
            ^                              ^
            | reads due schedules          | writes job results
            | writes occurrences, jobs     | reads/writes leases
            | reads/writes leases          |
            |                              |
+-----------|------------------------------|------------------------+
|           |        DATA PLANE            |                        |
|  +--------+----------+     +-------------+-------+               |
|  | Scheduler Worker   |     | Dependency Resolver |               |
|  | - lease mgmt       |     | - completion events |               |
|  | - materialization   |     | - state transitions |               |
|  | - time wheel        |     | - timeout checks    |               |
|  | - hint broadcast    |     +---------------------+               |
|  +--------+----------+                                            |
|           |                                                       |
+-----------+-------------------------------------------------------+
            | WebSocket: hints + commands
            v
+------------------------------------------------------------------+
|                      EXECUTION LAYER                              |
|                                                                   |
|  +-----------------------+                                        |
|  | Executor              |                                        |
|  | - pull-claim loop     |                                        |
|  | - handler invocation  |                                        |
|  | - result reporting    |                                        |
|  | - retry engine        |                                        |
|  +-----------------------+                                        |
+------------------------------------------------------------------+
```

### What Talks to What

| Source | Destination | Protocol | Purpose |
|--------|------------|----------|---------|
| Client | Manager API | HTTP/REST | Schedule CRUD |
| Manager | PostgreSQL | SQL | Write definitions, states, audit logs |
| Scheduler Worker | PostgreSQL | SQL | Read due schedules, write occurrences/jobs, manage leases |
| Scheduler Worker | Executor | WebSocket | Push hints, control commands |
| Executor | PostgreSQL | SQL | Lease jobs (`FOR UPDATE SKIP LOCKED`), write runs |
| Executor | Handler | HTTP/gRPC | Invoke task handler with payload |
| Dependency Resolver | PostgreSQL | SQL | Read completion events, update dependency states |

---

## 10. Data Flow

### Schedule Creation to Job Execution (Complete Path)

```
1. Client --> Manager API: CreateSchedule(definition)
2. Manager: validate cron/type, check DAG, enforce quota
3. Manager --> DB: INSERT schedule_definitions, INSERT schedule_states(next_fire_time)
4. Manager --> DB: INSERT audit_logs

5. Scheduler Worker (owns partition): poll schedule_states WHERE next_fire_time <= now()
6. Scheduler Worker: compute occurrences from definition, apply misfire policy
7. Scheduler Worker --> DB: INSERT occurrences (with dedupe_key UNIQUE constraint)
8. Scheduler Worker --> DB: INSERT jobs (state='queued', idempotency_key UNIQUE)
9. Scheduler Worker --> DB: UPDATE schedule_states SET next_fire_time = next()

10. Scheduler Worker --> Executor (WebSocket): hint("jobs available, partition=X")

11. Executor --> DB: UPDATE jobs SET state='leased' ... FOR UPDATE SKIP LOCKED
12. Executor: invoke handler(payload, idempotency_key)
13. Executor --> DB: INSERT runs(state='started')
14. Executor: receive handler result
15. Executor --> DB: UPDATE runs SET state='completed', UPDATE jobs SET state='succeeded'

16. Dependency Resolver: detect job completion
17. Dependency Resolver --> DB: UPDATE dependency_states SET state='ready'
18. Dependency Resolver: release dependent jobs (state -> 'queued')
```

### Partition Rebalance Flow

```
1. Worker A dies (or lease expires)
2. Worker B: scan leases WHERE expires_at < now()
3. Worker B --> DB: acquire lease (fencing_token incremented)
4. Worker B --> DB: load all 'due' occurrences for partition
5. Worker B: rebuild memory wheel from loaded occurrences
6. Worker B: apply misfire policy to past-due occurrences
7. Worker B: resume normal tick processing
```

---

## 11. Suggested Build Order

The build order follows dependency chains. Each phase produces a testable, functional increment.

### Phase 1: Foundation (Schema + Core Domain)
**What:** Database schema, migrations, domain models, configuration
**Why first:** Everything depends on the schema and domain types
**Produces:** Runnable migrations, Go structs for all entities, config loading
**Dependencies:** None

### Phase 2: Lease Infrastructure
**What:** Lease table operations (acquire, renew, release, fencing), partition assignment
**Why second:** Every data plane operation is gated by lease ownership
**Produces:** Tested lease manager with split-brain prevention
**Dependencies:** Phase 1 (schema)

### Phase 3: Control Plane (Manager API)
**What:** Schedule CRUD API, definition validation, DAG validation, quota enforcement, audit logging
**Why third:** Establishes API contracts and produces the data that scheduler consumes
**Produces:** HTTP API that can create/update/pause/delete schedules
**Dependencies:** Phase 1 (schema), Phase 2 (lease infra for fencing, optional)

### Phase 4: Occurrence Materialization (DB-only)
**What:** Scheduler loop that polls `schedule_states.next_fire_time`, computes occurrences, applies misfire policy, inserts jobs
**Why fourth:** Core scheduling logic, but initially without time wheel optimization
**Produces:** Functional scheduler that creates jobs at the right time (with poll-based latency)
**Dependencies:** Phase 1 (schema), Phase 2 (lease ownership), Phase 3 (schedule definitions exist)

### Phase 5: Executor Pull Loop
**What:** Executor that polls for queued jobs, leases them (`SKIP LOCKED`), invokes handlers, reports results
**Why fifth:** Completes the end-to-end flow from schedule creation to job execution
**Produces:** Full schedule-to-execution pipeline (pull-only, no WebSocket yet)
**Dependencies:** Phase 1-4 (jobs must exist in DB)

### Phase 6: Time Wheel Optimization
**What:** Memory time wheel, promotion loop, reconciliation on restart/rebalance
**Why sixth:** Performance optimization on top of the working DB-only path
**Produces:** Lower dispatch latency, reduced DB load on the hot path
**Dependencies:** Phase 4 (occurrence materialization must work without wheel)

### Phase 7: WebSocket Infrastructure
**What:** WebSocket server in scheduler, connection management, hint broadcasting, control commands
**Why seventh:** Latency optimization and operational control on top of the working pull path
**Produces:** Near-instant job dispatch, graceful drain/rebalance commands
**Dependencies:** Phase 5 (executor pull loop works without WebSocket)

### Phase 8: Dependency Resolution
**What:** Dependency resolver service (or co-located logic), DAG tracking, completion events, timeout enforcement
**Why eighth:** Additive feature that gates job dispatch based on upstream completion
**Produces:** DAG-style job workflows with all/any/threshold resolution
**Dependencies:** Phase 5 (job execution and completion must work)

### Phase 9: Observability + Operations
**What:** Metrics (due lag, queue depth, lease churn), tracing (schedule->occurrence->job->run), audit log queries, data retention
**Why last:** Cross-cutting concerns that instrument the existing system
**Produces:** Production-ready observability and operational tooling
**Dependencies:** All prior phases (instruments existing code paths)

### Build Order Dependency Graph

```
Phase 1: Schema + Domain
    |
    v
Phase 2: Lease Infrastructure
    |
    +------+------+
    |             |
    v             v
Phase 3:      Phase 4:
Manager API   Materialization (DB-only)
    |             |
    +------+------+
           |
           v
       Phase 5: Executor Pull Loop
           |
     +-----+-----+
     |           |
     v           v
Phase 6:     Phase 7:
Time Wheel   WebSocket
     |           |
     +-----+-----+
           |
           v
       Phase 8: Dependency Resolution
           |
           v
       Phase 9: Observability
```

---

## 12. Key Architectural Risks and Mitigations

| Risk | Mitigation | Phase |
|------|-----------|-------|
| Split-brain on partition ownership | Fencing tokens on all writes, lease validation in every DB mutation | Phase 2 |
| Duplicate occurrence materialization | `dedupe_key` UNIQUE constraint in DB, idempotent insert pattern | Phase 4 |
| Memory wheel diverges from DB | DB is always authoritative; wheel rebuilt from DB on any doubt; reconciliation on restart | Phase 6 |
| WebSocket connection storms on rebalance | Exponential backoff on reconnect, connection rate limiting | Phase 7 |
| Dependency resolution storms (fan-out) | Batch dependency state updates, DAG depth limits, fan-out warnings | Phase 8 |
| Lease flapping under load | Conservative TTL (30s), churn rate monitoring, backoff on renewal failure | Phase 2 |
| DB connection exhaustion | PgBouncer or pgx pool with strict limits, separate pools per service role | Phase 1 |

---

## 13. Quality Gate Verification

- [x] **Components clearly defined with boundaries:** Manager (control plane), Scheduler Worker (data plane), Executor (execution layer), Dependency Resolver (resolution), PostgreSQL (persistence). Each has explicit responsibilities and interfaces.
- [x] **Data flow direction explicit:** Section 10 traces the complete path from schedule creation through occurrence materialization, job dispatch, execution, and dependency resolution, with every DB read/write direction documented.
- [x] **Build order implications noted:** Every section (2-8) ends with a build order implication. Section 11 synthesizes these into a 9-phase build order with an explicit dependency graph showing what can be parallelized and what must be sequential.

---

*Architecture research completed: 2026-02-21*
*Source: Domain expertise in distributed systems, scheduling architectures, PostgreSQL performance patterns, and WebSocket communication. Grounded in Tick Engine concepts.md and project specification.*
