# Architecture Patterns: v1.1 Runtime Engine Integration

**Domain:** Distributed scheduling system runtime engine
**Researched:** 2026-02-24
**Confidence:** HIGH (based on existing codebase analysis + established patterns)

---

## 1. Current Architecture Snapshot

Before describing v1.1 changes, here is what v1.0 shipped:

```
                  +-----------------------+
                  | Manager (Control)     |
                  | CRUD, validation,     |
                  | DAG checks, quotas,   |
                  | audit, idempotency    |
                  +----------+------------+
                             |
                     [schedule writes]
                             |
                             v
+----------------------------+----------------------------+
|                 PostgreSQL (Durable Store)               |
| schedule_definitions, schedule_states, occurrences,      |
| jobs, runs, leases, dead_letters, audit_log,            |
| idempotency_keys                                        |
| [hash-partitioned: 16 DB partitions per table]          |
+----------+----------------------------+---------+-------+
           |                            |         ^
   [lease ops via                [schedule/job    |
    dedicated pool]               queries via     |
           |                      general pool]   |
           v                            |    [run results]
+----------+------------+              |         |
| Partition Manager     |              v         |
| Raft -> Ring -> Lease |   +--------+---------+-+
| 256 app partitions    |   | Materializer       |
+----------+------------+   | tick-driven loop   |
           |                | per-partition scan  |
           |                | misfire policy      |
           |                +---------+----------+
           |                          |
           |                   [direct handoff]
           |                          |
           |                          v
           |                +---------+----------+
           |                | Dispatcher          |
           |                | handler routing     |
           |                | heartbeat loop      |
           |                | retry engine        |
           |                | dead-letter         |
           |                | per-executor sem    |
           |                +--------------------+
```

### Key v1.0 Facts

| Component | Package | Key Interface/Type |
|---|---|---|
| API server | `internal/api` | chi.Router, Dependencies |
| Schedule CRUD | `internal/service` | ScheduleService |
| DAG validation | `internal/service` | DetectCycle() |
| Materializer | `internal/scheduler` | Materializer, PartitionOwner |
| Dispatcher | `internal/dispatch` | Dispatcher, Handler, DispatchRequest |
| Recovery | `internal/dispatch` | RecoveryScanner |
| Partition mgmt | `internal/partition` | Manager, LeaseStore, Ring, FencedExec |
| Cluster | `internal/cluster` | Node (Raft), FSM, Member |
| Config | `internal/config` | Config (koanf + TOML + env) |
| Domain | `internal/domain` | Job, Run, ScheduleDefinition, ScheduleState, etc. |
| Repository | `internal/repository` | Per-entity repositories (pgx) |
| Storage | `internal/storage/postgres` | Pools (General + Lease), Migrations |

### Current Data Flow (v1.0)

1. **Schedule creation:** API -> ScheduleService -> partition.AssignPartition -> DB (definition + state + audit)
2. **Materialization:** time.Ticker(1s) -> Materializer.tick() -> for each owned partition -> QueryDueSchedules -> ComputeOccurrences -> ApplyMisfirePolicy -> insert occurrence + job in TX -> commit -> Dispatcher.Dispatch()
3. **Execution:** Dispatcher.Dispatch() -> semaphore check -> goroutine -> handler.Execute() -> processResult -> success/retry/dead-letter
4. **Recovery:** RecoveryScanner.RunPeriodic() -> FindStaleRunningJobs -> FailStaleJob / ClaimQueuedJobs -> re-dispatch
5. **Lease lifecycle:** Manager.Start() -> acquireTargetPartitions -> renewalLoop (every 5s) -> batch RenewAll + passive rebalance

### Critical Invariants to Preserve

- **DB is source of truth.** Memory structures are caches; DB state is authoritative.
- **Fencing tokens prevent split-brain.** Every partition-scoped write uses FencedExec with `WHERE fencing_token = $N`.
- **At-least-once delivery.** Idempotency keys + dedupe keys prevent duplicate effects.
- **Dual connection pools.** Lease operations use a dedicated pool to prevent starvation.
- **Partition ownership is per-node.** Each partition is owned by exactly one node at a time via leases.

---

## 2. v1.1 Feature Integration Map

### 2.1 New Packages Required

| New Package | Responsibility | Depends On |
|---|---|---|
| `internal/timewheel` | Per-partition memory wheel, promotion from DB, reconcile on rebalance | `internal/partition`, `internal/repository` |
| `internal/wsconn` | WebSocket connection manager, push-hint dispatch, control plane commands | `internal/dispatch`, `internal/partition` |
| `internal/dag` | Runtime dependency resolution (all/any/threshold) | `internal/repository`, `internal/domain` |
| `internal/metrics` | Prometheus metric definitions, collectors, /metrics endpoint | `internal/scheduler`, `internal/dispatch`, `internal/partition` |
| `internal/history` | History API service + handler | `internal/repository` |
| `internal/retention` | TTL-based cleanup for completed runs, jobs, dead-letter archival | `internal/repository` |

### 2.2 Modified Existing Packages

| Existing Package | What Changes | Why |
|---|---|---|
| `internal/scheduler` | Materializer now loads into time wheel instead of direct dispatch; promotion loop replaces tick-driven DB scan | Time wheel is the new near-term index |
| `internal/dispatch` | Dispatcher gains WebSocket push-hint path alongside existing in-process path; backpressure signaling | WebSocket replaces DB polling for executor notification |
| `internal/partition` | Manager emits partition-gained/lost events; triggers wheel rebuild on rebalance | Time wheel needs rebuild when partitions move |
| `internal/config` | New config sections: timewheel, websocket, metrics, retention | Each feature needs tuning knobs |
| `internal/domain` | New DependencyState type; new metric-related constants | DAG runtime resolution needs state tracking |
| `internal/repository` | New queries: minute-bucket reads, dependency state CRUD, history queries, retention deletes | New DB access patterns |
| `internal/api` | New routes: /metrics, /v1/history, control plane WebSocket upgrade | New API surface |
| `internal/storage/migrations` | New migration: dependency_states table, minute_bucket index, history indexes, retention columns | Schema changes for new features |
| `cmd/tick-engine/main.go` | Wire new components into startup/shutdown sequence | Component lifecycle management |

---

## 3. Component Architecture: Time Wheel

### 3.1 Design

The time wheel is a **per-partition, in-memory data structure** that replaces the current Materializer's tick-driven DB scan for near-term work. The DB remains the source of truth via "minute-bucket" time-indexed rows.

```
                    DB (minute-bucket source of truth)
                    +----------------------------------+
                    | occurrences WHERE scheduled_time  |
                    | BETWEEN bucket_start AND          |
                    |         bucket_start + 1 minute   |
                    +----------------+-----------------+
                                     |
                              [promotion loop:
                               every 10s, load
                               next N minutes]
                                     |
                                     v
                    +----------------+-----------------+
                    | Per-Partition Memory Wheel        |
                    | 60 slots x 1-second tick          |
                    | HashMap[slot_index] -> []Job      |
                    | Advance pointer every 1s          |
                    +----------------+-----------------+
                                     |
                              [tick fires:
                               dequeue slot,
                               dispatch jobs]
                                     |
                                     v
                    +----------------+-----------------+
                    | Dispatch (WebSocket hint or       |
                    | in-process handler call)          |
                    +----------------------------------+
```

### 3.2 Wheel Structure

```go
// internal/timewheel/wheel.go

type Wheel struct {
    mu          sync.Mutex
    partitionID int
    fencingTkn  int64
    tickSize    time.Duration       // 1 second
    slots       int                 // 60 (1 minute of slots)
    current     int                 // current slot pointer
    buckets     []map[string]*Entry // slot -> jobID -> entry
    baseTime    time.Time           // time of slot[0]
    logger      *slog.Logger
}

type Entry struct {
    JobID         string
    ScheduleID    string
    TenantID      string
    ScheduledTime time.Time
    HandlerRef    string
    RetryConfig   json.RawMessage
    Priority      int
}
```

### 3.3 Integration with Existing Materializer

The existing `Materializer` changes from "scan DB -> create jobs -> dispatch" to "scan DB -> create jobs -> insert into wheel". The wheel's tick loop then dispatches.

**Current flow (v1.0):**
```
Materializer.tick() -> QueryDueSchedules -> InsertJobs -> Dispatcher.Dispatch()
```

**New flow (v1.1):**
```
Materializer.tick() -> QueryDueSchedules -> InsertJobs -> Wheel.Add(job)
Wheel.Tick()        -> dequeue slot       -> Dispatcher.Dispatch() or WS hint
```

The Materializer interface `JobDispatcher` changes. Instead of dispatching directly, it inserts into the wheel. The wheel owns the dispatch timing.

**Key interface change:**

```go
// New interface replacing JobDispatcher in Materializer
type WheelInserter interface {
    Add(entry *Entry) error
}
```

### 3.4 Promotion Loop

A separate goroutine per partition loads upcoming minute-buckets from DB into the wheel:

```go
// Runs every promotion_window/2 (default: every 30s for 2-minute window)
func (p *Promoter) Run(ctx context.Context) {
    ticker := time.NewTicker(p.cfg.PromotionInterval)
    for {
        select {
        case <-ticker.C:
            p.promote(ctx)
        case <-ctx.Done():
            return
        }
    }
}

func (p *Promoter) promote(ctx context.Context) {
    // Load jobs from DB for next promotion_window
    // Only for owned partitions
    // Dedupe against what is already in wheel
    // Insert new entries
}
```

### 3.5 Rebalance Reconciliation

When the partition Manager gains or loses partitions, the wheel must be rebuilt or drained:

```go
// Manager emits events when partitions change
type PartitionEvent struct {
    Type        PartitionEventType // Gained, Lost
    PartitionID int
    FencingToken int64
}

// WheelManager listens for partition events
func (wm *WheelManager) OnPartitionGained(partID int, token int64) {
    // 1. Create new Wheel for partition
    // 2. Load current and upcoming minute-buckets from DB
    // 3. Reconcile in-flight jobs (check DB state, skip already-running)
    // 4. Start tick loop and promotion loop
}

func (wm *WheelManager) OnPartitionLost(partID int) {
    // 1. Stop tick loop and promotion loop
    // 2. Drain wheel (jobs stay in DB, will be picked up by new owner)
    // 3. Destroy wheel
}
```

### 3.6 DB Minute-Bucket Schema Addition

New index on jobs table for efficient bucket queries:

```sql
-- Minute-bucket index for promotion queries
CREATE INDEX idx_jobs_partition_bucket ON jobs (partition_id, scheduled_time)
WHERE state = 'queued';
```

This leverages the existing `partition_id` column and `scheduled_time` column. No new table needed -- the existing `jobs` table with state='queued' IS the minute-bucket tier.

---

## 4. Component Architecture: WebSocket Dispatch

### 4.1 Push-Hint / Pull-Claim Pattern

The WebSocket layer is a **notification optimization**, not a replacement for DB-authoritative dispatch. Hints tell executors "a job is ready"; executors still lease from DB.

```
Scheduler Node                          Executor
+------------------+                    +------------------+
| Wheel.Tick()     |  --[WS hint]-->   | OnHint()         |
| "job X is ready" |                    | "pull job X"     |
+------------------+                    +--------+---------+
                                                 |
                                        [SELECT FOR UPDATE
                                         SKIP LOCKED]
                                                 |
                                                 v
                                        +--------+---------+
                                        | Execute handler  |
                                        | Report result    |
                                        +------------------+
```

### 4.2 Connection Manager

```go
// internal/wsconn/manager.go

type Manager struct {
    mu          sync.RWMutex
    connections map[string]*Conn  // executorID -> connection
    router      PartitionRouter   // maps partitionID -> executorIDs
    logger      *slog.Logger
}

type Conn struct {
    ID          string
    ws          *websocket.Conn
    partitions  []int             // partitions this executor can handle
    capacity    int               // current available slots
    sendCh      chan Message       // buffered channel for outbound messages
    closeCh     chan struct{}
}

type Message struct {
    Type    MessageType // Hint, Command, Ack, Heartbeat
    Payload json.RawMessage
}
```

### 4.3 Hybrid Dispatch Model

WebSocket dispatch does NOT replace the existing in-process dispatch path. It adds a second path:

```
Wheel.Tick() -> dequeue slot -> for each job:
  IF in-process handler registered for job.HandlerRef:
    Dispatcher.Dispatch(ctx, req)          // existing path
  ELSE IF WebSocket executor connected for job.PartitionKey:
    wsconn.Manager.SendHint(job)           // new path
  ELSE:
    leave job in 'queued' state            // recovery scanner picks up
```

This preserves backward compatibility. Applications using tick-engine as an embedded library (in-process handlers) continue to work exactly as before. WebSocket dispatch is additive.

### 4.4 Executor Protocol

The WebSocket protocol uses JSON messages:

```
Scheduler -> Executor:
  {"type": "hint", "job_id": "...", "partition_key": "...", "handler_ref": "...", "priority": 0}
  {"type": "command", "command_id": "...", "action": "pause|resume|drain|throttle", ...}
  {"type": "heartbeat_req"}

Executor -> Scheduler:
  {"type": "claim_result", "job_id": "...", "status": "claimed|skipped|error"}
  {"type": "job_result", "job_id": "...", "status": "succeeded|failed", ...}
  {"type": "heartbeat_ack", "capacity": 42}
  {"type": "command_ack", "command_id": "...", "status": "ok|rejected"}
```

### 4.5 Backpressure Integration

Executors report capacity via heartbeat acks. The connection manager tracks this:

```go
func (m *Manager) SendHint(job *Entry) error {
    conn := m.routeToExecutor(job)
    if conn == nil {
        return ErrNoExecutor
    }
    if conn.capacity <= 0 {
        return ErrBackpressure // leave job queued, will retry on next tick
    }
    conn.capacity--
    return conn.Send(HintMessage(job))
}
```

### 4.6 HTTP Upgrade Path

The WebSocket endpoint lives alongside the existing chi router:

```go
// Added to api.NewRouter()
r.Get("/ws/executor", wsconn.UpgradeHandler(wsManager))
```

Executors connect with:
```
GET /ws/executor?executor_id=...&partitions=1,2,3&capacity=100
Upgrade: websocket
```

### 4.7 Library Choice

Use `github.com/coder/websocket` (formerly nhooyr.io/websocket) because:
- Native `context.Context` support throughout (matches existing Go patterns)
- Lighter API surface than gorilla/websocket
- Actively maintained by Coder
- Better fit for the push-hint pattern (context cancellation on disconnect)

---

## 5. Component Architecture: DAG Runtime Resolution

### 5.1 Current State (v1.0)

v1.0 has:
- `depends_on JSONB` column on `schedule_definitions` storing upstream schedule IDs
- `DetectCycle()` function in `internal/service/dag.go` for creation-time validation
- No runtime enforcement -- jobs from dependent schedules fire regardless of upstream status

### 5.2 v1.1 Addition: Runtime Resolution

A new `DependencyResolver` component watches for job completions and gates dependent job release:

```
Job A completes (succeeded)
        |
        v
DependencyResolver.OnJobComplete(jobA)
        |
    [query: what jobs depend on A's schedule?]
        |
    [for each dependent job in 'pending_deps' state:]
        |
    [check resolution mode (all/any/threshold)]
        |
    [if deps met: transition job to 'queued']
        |
    [if timeout: transition to 'dep_failed']
```

### 5.3 New Domain Types

```go
// internal/domain/dependency_state.go

const (
    DepStatePending DependencyStatus = "pending"
    DepStateReady   DependencyStatus = "ready"
    DepStateBlocked DependencyStatus = "blocked"
    DepStateFailed  DependencyStatus = "failed"
)

type DependencyState struct {
    ID              ulid.ULID
    TenantID        ulid.ULID
    JobID           ulid.ULID          // the dependent (downstream) job
    ScheduleID      ulid.ULID
    UpstreamJobID   *ulid.ULID         // specific upstream job (nil if not yet materialized)
    UpstreamSchedID ulid.ULID          // upstream schedule
    Status          DependencyStatus
    Mode            string             // "all", "any", "threshold"
    Threshold       *int               // for threshold mode
    TimeoutAt       *time.Time
    ResolvedAt      *time.Time
    CreatedAt       time.Time
    UpdatedAt       time.Time
}
```

### 5.4 New DB Table

```sql
CREATE TABLE dependency_states (
    dep_state_id    TEXT         NOT NULL,
    tenant_id       TEXT         NOT NULL,
    job_id          TEXT         NOT NULL,
    schedule_id     TEXT         NOT NULL,
    upstream_job_id TEXT,
    upstream_sched_id TEXT       NOT NULL,
    status          TEXT         NOT NULL DEFAULT 'pending',
    mode            TEXT         NOT NULL DEFAULT 'all',
    threshold       INT,
    timeout_at      TIMESTAMPTZ,
    resolved_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dep_state_id, schedule_id)
) PARTITION BY HASH (schedule_id);
-- 16 hash partitions (matching existing pattern)
```

### 5.5 Integration Points

The DAG resolver hooks into two places:

1. **Job creation (Materializer):** When creating a job for a schedule with `depends_on`, create DependencyState rows and set job state to `pending_deps` instead of `queued`.

2. **Job completion (Dispatcher):** After `handleSuccess()`, call `resolver.OnJobComplete(job)` to check if downstream jobs can be unblocked.

**Materializer change:**

```go
// In buildJob(), check if schedule has depends_on
if len(def.DependsOn) > 0 {
    job.State = domain.JobStatePendingDeps  // NEW state
    // Create dependency_state rows in same TX
}
```

**New job state:** `pending_deps` added between creation and `queued`. The state machine becomes:

```
[*] --> pending_deps --deps_met--> queued --lease--> running --> ...
                     --timeout--> dep_failed
```

### 5.6 Resolution Logic

```go
// internal/dag/resolver.go

type Resolver struct {
    depStateRepo DependencyStateRepository
    jobRepo      JobRepository
    txPool       TxBeginner
    logger       *slog.Logger
}

func (r *Resolver) OnJobComplete(ctx context.Context, completedJob *domain.Job) error {
    // 1. Find all dependency_states where upstream_sched_id = completedJob.ScheduleID
    //    AND status = 'pending'
    // 2. For each: update upstream_job_id, check if all/any/threshold conditions met
    // 3. If met: transition dependent job from pending_deps -> queued
    // 4. If timeout exceeded: transition to dep_failed
}
```

---

## 6. Component Architecture: Backpressure

### 6.1 Current Backpressure (v1.0)

v1.0 has per-executor concurrency limiting (semaphore in Dispatcher) and per-tenant concurrency checks. When capacity is full, jobs are left in `queued` state for later pickup.

### 6.2 v1.1 Additions

Three new backpressure mechanisms:

**A. Wheel-level backpressure:** When the wheel's dispatch rate exceeds downstream capacity, slow the tick rate or batch-limit dispatches per tick.

```go
type BackpressureConfig struct {
    MaxDispatchPerTick   int           // cap jobs dispatched per tick (default: 50)
    SlowdownThreshold    float64       // queue depth ratio triggering slowdown
    SaturationOverride   string        // misfire policy override under saturation
    TenantQueueDepthMax  int           // per-tenant queue depth limit
}
```

**B. Tenant-level queue depth:** Before the Materializer creates new jobs, check existing queued job count for the tenant. If above threshold, apply saturation override (switch misfire policy to `skip` or `next_only`).

```go
// In Materializer.processSchedule(), before creating jobs:
queueDepth, _ := jobRepo.CountQueuedForTenant(ctx, def.TenantID)
if queueDepth > cfg.TenantQueueDepthMax {
    // Override misfire policy to skip/next_only for this tick
}
```

**C. WebSocket capacity tracking:** Executors report capacity via heartbeat. When no executor has capacity, hints are suppressed and jobs stay queued.

### 6.3 Integration Points

| Backpressure Type | Where It Hooks | Existing vs New |
|---|---|---|
| Per-executor semaphore | Dispatcher.Dispatch() | Existing (v1.0) |
| Per-tenant concurrency | Dispatcher.Dispatch() | Existing (v1.0) |
| Max dispatch per tick | Wheel.Tick() | New |
| Tenant queue depth | Materializer.processSchedule() | New |
| WebSocket capacity | wsconn.Manager.SendHint() | New |
| Saturation override | Materializer misfire policy | New |

---

## 7. Component Architecture: Control Plane Commands

### 7.1 Design

Control plane commands reuse the WebSocket channel. Commands are directed at executors (drain, throttle) or at partitions (pause, resume, rebalance).

```go
type Command struct {
    CommandID   string          `json:"command_id"`
    Action      string          `json:"action"`       // pause, resume, drain, rebalance, throttle
    TargetType  string          `json:"target_type"`   // executor, partition, tenant
    TargetID    string          `json:"target_id"`
    Params      json.RawMessage `json:"params"`
    TTL         time.Duration   `json:"ttl"`
    IssuedAt    time.Time       `json:"issued_at"`
}
```

### 7.2 Command Flow

```
Admin API (POST /v1/commands)
        |
        v
CommandService (validate, persist to DB)
        |
        v
wsconn.Manager.BroadcastCommand(cmd)
        |
   [to relevant executors via WS]
        |
        v
Executor applies command locally
        |
   [ack/nack via WS]
        |
        v
CommandService.UpdateStatus(ack)
```

### 7.3 Safety Requirements

Per concepts.md: commands must include `command_id`, `version`, and `ttl` for idempotency and replay safety. The DB stores the command and its resolution status. The WebSocket is just the notification channel.

### 7.4 New API Endpoints

```
POST   /v1/commands          -- issue a command
GET    /v1/commands/{id}     -- check command status
GET    /v1/commands           -- list recent commands
```

---

## 8. Component Architecture: Observability

### 8.1 Metrics

Use `github.com/prometheus/client_golang` with a custom registry (not the default global registry) for testability.

**Metric definitions:**

```go
// internal/metrics/metrics.go

var (
    DueLag = prometheus.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "tick_due_lag_seconds",
        Help:    "Seconds between scheduled_time and actual dispatch time",
        Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60},
    }, []string{"tenant_id", "schedule_type"})

    JobLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "tick_job_latency_seconds",
        Help:    "End-to-end job execution latency",
        Buckets: prometheus.DefBuckets,
    }, []string{"tenant_id", "handler_ref", "status"})

    RetryCount = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "tick_retry_total",
        Help: "Total retry attempts",
    }, []string{"tenant_id", "handler_ref"})

    MisfireCount = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "tick_misfire_total",
        Help: "Total misfires by policy action",
    }, []string{"tenant_id", "policy", "action"})

    LeaseChurn = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "tick_lease_churn_total",
        Help: "Partition lease acquisitions and releases",
    }, []string{"event_type"})  // acquired, renewed, expired, released

    WheelSize = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "tick_wheel_entries",
        Help: "Current entries in memory time wheel",
    }, []string{"partition_id"})

    QueueDepth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "tick_queue_depth",
        Help: "Queued jobs per tenant",
    }, []string{"tenant_id"})

    WSConnections = prometheus.NewGauge(prometheus.GaugeOpts{
        Name: "tick_ws_connections",
        Help: "Active WebSocket executor connections",
    })
)
```

### 8.2 Instrumentation Points

| Metric | Where Measured | Component Modified |
|---|---|---|
| Due lag | Wheel.Tick() at dispatch time | `internal/timewheel` |
| Job latency | Dispatcher.processResult() | `internal/dispatch` |
| Retry count | Dispatcher.handleRetry() | `internal/dispatch` |
| Misfire count | Materializer.logMisfireDecision() | `internal/scheduler` |
| Lease churn | Manager.acquireTargetPartitions(), renewCycle() | `internal/partition` |
| Wheel size | Wheel.Add(), Wheel.Tick() | `internal/timewheel` |
| Queue depth | periodic gauge update from DB query | `internal/metrics` |
| WS connections | wsconn.Manager on connect/disconnect | `internal/wsconn` |

### 8.3 /metrics Endpoint

```go
// Added to api.NewRouter()
r.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
```

Uses a custom registry passed through the dependency graph, not the global default.

### 8.4 Structured Logging Enhancement

The existing `log/slog` usage needs correlation fields added systematically. Use `slog.With()` to create contextual loggers:

```go
// At job dispatch entry point:
logger := slog.With(
    "tenant_id", job.TenantID.String(),
    "schedule_id", job.ScheduleID.String(),
    "job_id", job.ID.String(),
    "run_id", runID.String(),
    "partition_id", job.PartitionID,
    "handler_ref", job.HandlerRef,
)
```

This is a cross-cutting change applied to Materializer, Dispatcher, RecoveryScanner, DAG Resolver, and WheelManager. No new library needed -- `log/slog` already supports this pattern.

---

## 9. Component Architecture: History API

### 9.1 Design

A read-only API for querying job and run history with filtering.

### 9.2 New Endpoints

```
GET /v1/history/jobs?schedule_id=...&status=...&from=...&to=...&page=...&limit=...
GET /v1/history/jobs/{id}
GET /v1/history/jobs/{id}/runs
GET /v1/history/runs?job_id=...&status=...&from=...&to=...
```

### 9.3 Implementation

```go
// internal/history/service.go

type Service struct {
    jobRepo  JobQueryRepository
    runRepo  RunQueryRepository
    logger   *slog.Logger
}

type JobFilter struct {
    TenantID   ulid.ULID
    ScheduleID *ulid.ULID
    Status     *string
    From       *time.Time
    To         *time.Time
    Offset     int
    Limit      int
}
```

### 9.4 DB Indexes

```sql
-- Composite index for history queries (jobs by tenant + time range)
CREATE INDEX idx_jobs_tenant_time ON jobs (tenant_id, created_at DESC, schedule_id)
WHERE state IN ('succeeded', 'failed', 'dead_lettered', 'timed_out', 'cancelled');

-- Composite index for runs by job (already partially covered by FK)
CREATE INDEX idx_runs_job_attempt ON runs (job_id, schedule_id, attempt DESC);
```

### 9.5 Integration

This is a purely additive feature. No existing components change. New handler registered in `api.NewRouter()`, new service created in `main.go`.

---

## 10. Component Architecture: Data Retention

### 10.1 Design

A background goroutine that periodically deletes old completed records based on configurable TTLs.

```go
// internal/retention/cleaner.go

type Cleaner struct {
    cfg    CleanerConfig
    pool   *pgxpool.Pool
    logger *slog.Logger
}

type CleanerConfig struct {
    JobRetentionDays       int           // Default: 30
    RunRetentionDays       int           // Default: 30
    DeadLetterRetentionDays int          // Default: 90
    AuditLogRetentionDays  int           // Default: 365
    ScanInterval           time.Duration // Default: 1 hour
    BatchSize              int           // Default: 1000
}
```

### 10.2 Cleanup Strategy

Use batched `DELETE ... WHERE created_at < ... LIMIT batch_size` with `pg_sleep(0.1)` between batches to avoid long-running transactions and lock contention.

```sql
-- Jobs: delete terminal-state jobs older than retention
DELETE FROM jobs
WHERE (job_id, schedule_id) IN (
    SELECT job_id, schedule_id FROM jobs
    WHERE state IN ('succeeded', 'cancelled', 'timed_out', 'dead_lettered')
    AND created_at < NOW() - INTERVAL '30 days'
    LIMIT 1000
);

-- Runs: cascade from jobs or independent TTL
DELETE FROM runs
WHERE (run_id, schedule_id) IN (
    SELECT run_id, schedule_id FROM runs
    WHERE created_at < NOW() - INTERVAL '30 days'
    LIMIT 1000
);
```

### 10.3 Integration

Runs as a background goroutine started from `main.go`, similar to RecoveryScanner.RunPeriodic(). No dependency on other v1.1 features.

---

## 11. Modified Startup/Shutdown Sequence

### 11.1 New Startup Order

```
 1. Config (existing)
 2. Pools (existing)
 3. Migrations (existing) -- now includes v1.1 schema changes
 4. Partition bootstrap (existing)
 5. Lease manager (existing)
 6. Metrics registry (NEW)
 7. Dispatcher (existing, modified with metrics + structured logging)
 8. Recovery scanner (existing, modified with structured logging)
 9. WebSocket manager (NEW)
10. Time wheel manager (NEW) -- depends on partition manager, dispatcher, WS manager
11. DAG resolver (NEW) -- depends on dispatcher (hooks into completion)
12. Materializer (existing, modified to use wheel inserter)
13. API router (existing, modified with new routes: /metrics, /ws/executor, /v1/history, /v1/commands)
14. History service + handler (NEW)
15. Retention cleaner (NEW)
16. HTTP server (existing)
17. Mark ready (existing)
```

### 11.2 New Shutdown Order

```
 1. HTTP server (stop accepting requests)
 2. WebSocket manager (close all connections, drain pending messages)
 3. Materializer (stop producing)
 4. Time wheel manager (stop ticks, drain wheels)
 5. DAG resolver (stop watching)
 6. Dispatcher (drain in-flight jobs)
 7. Retention cleaner (stop)
 8. Recovery scanner (stop)
 9. Lease manager (release all)
10. Raft node (shutdown)
11. Pools (close)
```

---

## 12. Data Flow Diagrams (v1.1)

### 12.1 Happy Path: Job Execution via WebSocket

```
Schedule fires at T
        |
Materializer.processSchedule()
        |
    [TX: insert occurrence + job (state=queued)]
        |
    [commit]
        |
Wheel.Add(job entry)
        |
    [1-second tick fires at T]
        |
Wheel.Tick() -> dequeue job entry
        |
    [route: WS executor available?]
        |  YES                      |  NO (in-process handler)
        v                           v
wsconn.SendHint(job)        Dispatcher.Dispatch(req)
        |                           |
   [WS: hint message]         [existing flow]
        |
Executor receives hint
        |
    [SELECT job WHERE job_id = X
     AND state = 'queued'
     FOR UPDATE SKIP LOCKED]
        |
    [claim: UPDATE state = 'running']
        |
Execute handler
        |
    [WS: job_result message]
        |
Dispatcher.processResult()
        |
    [success/retry/dead-letter]
        |
DAG Resolver.OnJobComplete()
        |
    [unblock downstream jobs if deps met]
```

### 12.2 Partition Rebalance Flow

```
New node joins cluster
        |
Raft FSM -> onChange -> Ring.UpdateMembers()
        |
Ring recalculates partition assignments
        |
Manager.renewCycle() detects new targets
        |
Manager.acquireTargetPartitions()
        |
    [acquire leases for new partitions]
        |
Manager emits PartitionGained events
        |
WheelManager.OnPartitionGained(partID, token)
        |
    [create wheel for partition]
    [load minute-buckets from DB]
    [reconcile: skip already-running jobs]
    [start tick + promotion loops]
        |
RecoveryScanner.ScanPartitions()
        |
    [fail stale running jobs]
    [re-dispatch orphaned queued jobs]
```

### 12.3 Backpressure Flow

```
Executor reports capacity=0 via WS heartbeat
        |
wsconn.Manager updates conn.capacity = 0
        |
Wheel.Tick() -> dequeue job -> wsconn.SendHint()
        |
    [ErrBackpressure: all executors full]
        |
Job stays in 'queued' state in wheel
        |
    [next tick: retry hint dispatch]
        |
    [if still full after N ticks: metrics.BackpressureCount++]
        |
Meanwhile: Materializer checks queue depth
        |
    [queue depth > threshold for tenant]
        |
    [override misfire policy to skip/next_only]
        |
    [log structured warning with tenant_id, queue_depth]
```

---

## 13. Anti-Patterns to Avoid

### Anti-Pattern 1: Time Wheel as Source of Truth

**What:** Treating in-memory wheel state as authoritative.
**Why bad:** Node crash loses all wheel state. Partition rebalance creates split-brain risk.
**Instead:** Wheel is a cache. DB is truth. On any ambiguity, re-read from DB. Promotion loop is the reconciliation mechanism.

### Anti-Pattern 2: Synchronous WebSocket Dispatch

**What:** Blocking the wheel tick loop waiting for executor ack.
**Why bad:** One slow executor blocks all jobs for that tick. Head-of-line blocking.
**Instead:** Hints are fire-and-forget. Send to buffered channel on Conn. If channel full, treat as backpressure. Executor claims asynchronously from DB.

### Anti-Pattern 3: Fat WebSocket Messages

**What:** Sending full job payload over WebSocket hint.
**Why bad:** Large payloads overwhelm the WS channel. Executor needs to read from DB anyway for authoritative state.
**Instead:** Hints contain only routing metadata: job_id, partition_key, handler_ref, priority. Executor fetches full job from DB during claim.

### Anti-Pattern 4: Global DAG Resolution

**What:** Single global resolver that processes all dependency events.
**Why bad:** Bottleneck. No partition isolation. Cross-partition dependency creates ordering issues.
**Instead:** Resolver runs per-partition. Dependencies that cross partitions use DB-based async resolution (write to dependency_states, pick up on next tick).

### Anti-Pattern 5: Unbounded Retention Deletes

**What:** `DELETE FROM jobs WHERE created_at < X` without LIMIT.
**Why bad:** Long-running transaction, table-level lock escalation, replication lag spike.
**Instead:** Batch deletes with LIMIT + sleep between batches. Use partial index on terminal states to avoid scanning active rows.

---

## 14. Scalability Considerations

| Concern | At 100 tenants | At 10K tenants | At 100K tenants |
|---|---|---|---|
| Wheel memory | ~10MB (60 slots x 256 partitions, sparse) | ~100MB | Shard across more nodes |
| WS connections | 10-50 executors, single manager | 100-500, need connection routing | Connection proxy layer |
| DB minute-bucket queries | Fast, partition-pruned | Add read replicas for history | Table partitioning by time |
| DAG resolution | Inline in tick loop | Async worker pool | Dedicated resolver service |
| Metrics cardinality | ~1K series | ~100K series | Drop tenant_id label, aggregate |
| Retention cleanup | Minutes per scan | Hours per scan | Partition by time for DROP PARTITION |

---

## 15. Suggested Build Order

The features have the following dependency chain:

```
Structured Logging (foundation, no deps)
        |
Observability Metrics (foundation, no deps)
        |
        +---> Time Wheel (needs metrics for instrumentation)
        |         |
        |         +---> WebSocket Dispatch (needs wheel for hint source)
        |         |         |
        |         |         +---> Control Plane Commands (needs WS channel)
        |         |         |
        |         |         +---> Backpressure (needs WS capacity tracking + wheel)
        |         |
        |         +---> DAG Resolution (needs job completion hooks from dispatcher)
        |
History API (no deps, purely additive)
        |
Data Retention (no deps, purely additive)
```

### Recommended Phase Order

1. **Structured Logging + Observability** -- Foundation for everything else. Cross-cutting. Retrofitting later is painful.
2. **Time Wheel** -- Core runtime change. Replaces the hot path (Materializer -> DB scan -> dispatch) with (Materializer -> wheel -> dispatch).
3. **WebSocket Dispatch** -- Builds on wheel (wheel fires, WS delivers). Needs backpressure design thought upfront.
4. **DAG Runtime Resolution** -- Needs new domain types, new DB table, hooks into Materializer + Dispatcher. Independent of WS.
5. **Backpressure** -- Ties together wheel dispatch rate + WS capacity + tenant queue depth. Needs all three to be meaningful.
6. **Control Plane Commands** -- Reuses WS channel. Lower priority; system works without it.
7. **History API** -- Purely additive, no dependencies, can be done anytime.
8. **Data Retention** -- Purely additive, no dependencies, should be last (needs history queries to exist first for validation).

### Rationale

- Logging/metrics first because every subsequent phase should emit metrics and use structured logging from the start. Retrofitting is expensive and error-prone.
- Time wheel before WebSocket because the wheel is the dispatch source. Without the wheel, WebSocket has no efficient hint source (would be polling DB, defeating the purpose).
- DAG resolution is semi-independent but needs the Dispatcher completion hook, which exists already. Can be built in parallel with WebSocket.
- Backpressure is a synthesis feature -- it needs wheel, WS, and tenant queue depth to all exist.
- History and retention are leaf features with no upstream dependencies.

---

## 16. Sources

- Existing codebase analysis: all files in `/Users/lee/Workspace/oss/tick-engine/internal/`
- [RussellLuo/timingwheel](https://github.com/RussellLuo/timingwheel) -- Go hierarchical timing wheel (Kafka-inspired)
- [Ratas hierarchical timer wheel](https://www.snellman.net/blog/archive/2016-07-27-ratas-hierarchical-timer-wheel/) -- Timer wheel theory
- [coder/websocket](https://github.com/coder/websocket) -- Minimal Go WebSocket library (recommended)
- [Prometheus client_golang](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus) -- Go Prometheus client
- [slog-context](https://github.com/veqryn/slog-context) -- Context-based slog attribute propagation (reference, not necessarily needed)
- [Go structured logging with slog](https://go.dev/blog/slog) -- Official slog guide
- [Go WebSocket comparison 2025](https://amf-co.com/which-golang-websocket-library-should-you-use-in-2025/) -- Library comparison
- [Dependency graph resolution in Go](https://dnaeon.github.io/dependency-graph-resolution-algorithm-in-go/) -- DAG resolution pattern
- concepts.md from project root (authoritative design document)
