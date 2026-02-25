# Phase 7: Two-Tier Time Wheel - Research

**Researched:** 2026-02-25
**Domain:** In-memory timing wheel data structure, DB-to-memory promotion pipeline, partition-aware dispatch
**Confidence:** HIGH

## Summary

Phase 7 replaces the current DB-polling materializer with a two-tier architecture: DB minute-buckets remain the authoritative source of truth while a per-partition in-memory 60-slot circular buffer (the "wheel") handles 1-second-tick dispatch without DB queries on the hot path. The current `Materializer` already runs a tick loop, queries `schedule_states` for due schedules, computes occurrences, creates jobs in DB, and dispatches them. Phase 7 splits this into two decoupled stages: (1) a **Promoter** that periodically queries DB minute-buckets within a lookahead window and loads them into the wheel, and (2) a **Wheel Ticker** that advances the wheel every second, fires due jobs from the current slot, and sends them to the dispatch queue. The existing `Dispatcher` remains unchanged -- it receives jobs from the dispatch queue instead of directly from the materializer.

The critical complexity is in three areas: the promotion pipeline (DB query, slot assignment, freshness), the mandatory DB re-check before dispatch (to catch paused/cancelled schedules that were already promoted), and partition rebalance reconciliation (rebuilding the wheel from DB when ownership changes, with misfire policy application for in-flight jobs).

**Primary recommendation:** Build the wheel as a pure Go data structure (60-element `[]*slotEntry` array with atomic current-slot index), use a buffered Go channel as the dispatch queue, and keep the promotion pipeline as a goroutine that runs on an event-driven basis (materializer notification) with a periodic fallback poll.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **Misfire policies**: Fire-if-within-window with per-schedule misfire window overriding a global default; misfired-beyond-window jobs get dead-letter entry plus Prometheus misfire counter; during rebalance, new owner waits a grace period before re-dispatching in-flight jobs (wait-then-redispatch to reduce double-fire)
- **Dispatch ordering**: FIFO by creation time when multiple jobs fire at same tick; wheel dispatches ALL jobs in current tick before advancing (no spill-to-next-tick; tick drift visible via metrics); each partition runs its own independent tick goroutine (no cross-partition sync); wheel pushes jobs into in-memory dispatch queue, separate dispatcher drains queue to executors
- **Configuration surface**: Tick interval (1s) and slot count (60) are hardcoded; promotion lookahead window is node-level config (env var or config file), default 2 minutes; dispatch queue max depth is configurable with sensible default; rebalance grace period is separate config from per-schedule misfire window
- **Promotion freshness**: Event-driven promotion (materializer notifies promoter when new minute-buckets are created) with periodic poll as fallback; mandatory DB re-check at dispatch time (per-job, not batched) to catch paused/cancelled; promoted jobs from paused/cancelled schedules marked as "skipped" in DB (queryable, not silently dropped); skipped is final -- resuming a paused schedule does not re-evaluate previously skipped jobs

### Claude's Discretion
- Exact dispatch queue implementation (Go channel, ring buffer, etc.)
- Promotion poll interval for the fallback mechanism
- DB query optimization for per-job re-check at dispatch time
- Wheel data structure internals and slot management
- Grace period default value for rebalance wait-then-redispatch

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| TWHL-01 | Per-partition memory wheel with 1-second tick and 60-slot circular buffer dispatches due jobs each tick | Wheel data structure pattern, slot management, tick goroutine pattern, dispatch queue |
| TWHL-02 | DB minute-buckets serve as source of truth with indexed column for efficient promotion queries | Promotion query design, minute-bucket concept (truncate scheduled_time to minute), DB index for lookahead window query |
| TWHL-03 | Configurable promotion window per node loads upcoming DB minute-buckets into memory wheel (default 2 minutes lookahead) | Promoter goroutine, event-driven + poll fallback, config integration, slot assignment from scheduled_time |
| TWHL-04 | On partition rebalance, new owner rebuilds memory wheel from DB and reconciles in-flight jobs with misfire policies | Wheel rebuild from DB, grace period wait, misfire policy application, dead-letter for beyond-window jobs |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Go standard library (`sync`, `sync/atomic`, `time`) | Go 1.25 | Wheel data structure, tick goroutine, atomic slot pointer | No external dependency needed for a 60-slot array with a goroutine ticker |
| `github.com/jackc/pgx/v5` | v5.8.0 | DB queries for promotion and dispatch-time re-check | Already in use; promotion queries are standard SELECT with time-range WHERE |
| `github.com/prometheus/client_golang` | v1.21.1 | Tick drift metric, wheel size gauge, promotion latency histogram | Already in use; follows Phase 6 allowlist pattern |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `log/slog` | stdlib | Structured logging with correlation context | All wheel operations; follows Phase 6 `WithCorrelation`/`LogFromContext` pattern |
| `github.com/oklog/ulid/v2` | v2.1.1 | ID generation for any new records | Already in use throughout codebase |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Hand-built 60-slot array | `github.com/RussellLuo/timingwheel` | External lib is hierarchical and designed for arbitrary timer registration; our use case is simpler (fixed 60 slots, 1-second resolution, bulk load from DB). Hand-built is more appropriate. |
| Go buffered channel for dispatch queue | Ring buffer with sync.Mutex | Channel provides built-in blocking semantics, select integration, and backpressure. Ring buffer only needed if channel overhead becomes measurable (unlikely at 1000 QPS). Use channel. |
| Periodic-only promotion | Event-driven + periodic fallback | Event-driven reduces promotion lag from poll-interval to near-zero. Periodic fallback catches edge cases (missed events, startup). Both needed per CONTEXT.md decision. |

**Installation:**
No new dependencies required. Everything builds on Go stdlib + existing project dependencies.

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── scheduler/
│   ├── wheel.go              # TimeWheel struct: 60-slot circular buffer, Add/Tick/Rebuild methods
│   ├── wheel_test.go         # Unit tests for wheel operations
│   ├── promoter.go           # Promoter: DB -> wheel pipeline, event-driven + poll fallback
│   ├── promoter_test.go      # Unit tests for promoter
│   ├── wheelmanager.go       # WheelManager: per-partition wheel lifecycle, tick goroutine, rebalance
│   ├── wheelmanager_test.go  # Unit tests for wheel manager
│   ├── materializer.go       # MODIFIED: now notifies promoter after creating minute-buckets
│   ├── occurrence.go         # UNCHANGED
│   ├── misfire.go            # UNCHANGED (reused for rebalance reconciliation)
│   └── dst.go                # UNCHANGED
├── dispatch/
│   ├── dispatcher.go         # MODIFIED: accepts jobs from dispatch queue channel instead of direct call
│   └── recovery.go           # MODIFIED: recovery scanner also rebuilds wheel state
├── config/
│   └── config.go             # MODIFIED: add WheelConfig section
└── domain/
    └── job.go                # UNCHANGED
```

### Pattern 1: 60-Slot Circular Buffer (TimeWheel)
**What:** A fixed-size array of 60 slots where each slot holds a list of jobs scheduled to fire at that second within the current minute. The wheel advances one slot per second via an atomic pointer.
**When to use:** Every partition gets its own wheel instance.
**Example:**
```go
// internal/scheduler/wheel.go
const SlotCount = 60

// WheelEntry represents a job promoted into the wheel awaiting dispatch.
type WheelEntry struct {
    Job         *domain.Job
    ScheduleID  string
    HandlerRef  string
    RetryConfig json.RawMessage
    ScheduledAt time.Time // original scheduled time for ordering
}

// TimeWheel is a 60-slot circular buffer for per-partition job dispatch.
type TimeWheel struct {
    mu       sync.Mutex
    slots    [SlotCount][]*WheelEntry // each slot is a slice of entries
    current  int                       // current slot index (0-59)
    baseTime time.Time                 // wall-clock time of slot 0
}

// NewTimeWheel creates a wheel anchored to the current minute boundary.
func NewTimeWheel(now time.Time) *TimeWheel {
    base := now.Truncate(time.Minute)
    return &TimeWheel{
        baseTime: base,
        current:  now.Second(),
    }
}

// Add places a job into the correct slot based on its scheduled second.
func (w *TimeWheel) Add(entry *WheelEntry) {
    w.mu.Lock()
    defer w.mu.Unlock()
    slot := entry.ScheduledAt.Second()
    w.slots[slot] = append(w.slots[slot], entry)
    // Sort by creation time for FIFO within same tick (per CONTEXT.md)
    sort.Slice(w.slots[slot], func(i, j int) bool {
        return w.slots[slot][i].Job.CreatedAt.Before(w.slots[slot][j].Job.CreatedAt)
    })
}

// Tick drains the current slot and advances the pointer. Returns all entries.
func (w *TimeWheel) Tick() []*WheelEntry {
    w.mu.Lock()
    defer w.mu.Unlock()
    entries := w.slots[w.current]
    w.slots[w.current] = nil // clear the slot
    w.current = (w.current + 1) % SlotCount
    return entries
}

// Clear removes all entries from all slots. Used on rebalance.
func (w *TimeWheel) Clear() {
    w.mu.Lock()
    defer w.mu.Unlock()
    for i := range w.slots {
        w.slots[i] = nil
    }
}

// Size returns total number of entries across all slots.
func (w *TimeWheel) Size() int {
    w.mu.Lock()
    defer w.mu.Unlock()
    n := 0
    for _, slot := range w.slots {
        n += len(slot)
    }
    return n
}
```

### Pattern 2: Promoter (DB -> Wheel Pipeline)
**What:** A goroutine per partition that loads upcoming jobs from DB minute-buckets into the wheel. Runs on two triggers: (a) event-driven notification from the materializer when new jobs are created, and (b) periodic poll as fallback.
**When to use:** One promoter per partition, started when partition is acquired.
**Example:**
```go
// internal/scheduler/promoter.go
type PromoterConfig struct {
    LookaheadWindow time.Duration // Default 2 minutes
    PollInterval    time.Duration // Fallback poll interval (e.g., 10s)
}

type Promoter struct {
    cfg         PromoterConfig
    partitionID int
    wheel       *TimeWheel
    store       PromotionStore // interface for DB queries
    notifyCh    chan struct{}   // event-driven trigger from materializer
    logger      *slog.Logger
}

// PromotionStore queries DB for jobs within the promotion window.
type PromotionStore interface {
    // QueryUpcomingJobs returns queued jobs for a partition with
    // scheduled_time between now and now+lookahead.
    QueryUpcomingJobs(ctx context.Context, partitionID int,
        from, to time.Time, limit int) ([]*PromotionEntry, error)
}

func (p *Promoter) Run(ctx context.Context) {
    // Initial promotion on startup
    p.promote(ctx)

    ticker := time.NewTicker(p.cfg.PollInterval)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-p.notifyCh:
            p.promote(ctx)
        case <-ticker.C:
            p.promote(ctx)
        }
    }
}

func (p *Promoter) promote(ctx context.Context) {
    now := time.Now().UTC()
    to := now.Add(p.cfg.LookaheadWindow)
    entries, err := p.store.QueryUpcomingJobs(ctx, p.partitionID, now, to, 1000)
    if err != nil {
        p.logger.Error("promotion query failed", "partition_id", p.partitionID, "error", err)
        return
    }
    for _, e := range entries {
        p.wheel.Add(e.ToWheelEntry())
    }
}
```

### Pattern 3: Dispatch Queue (Channel-Based)
**What:** A buffered Go channel sits between the wheel ticker and the dispatcher. The ticker pushes jobs after DB re-check; the dispatcher (or future WebSocket layer in Phase 8) drains the channel.
**When to use:** One dispatch queue per node (shared across partitions).
**Example:**
```go
// Dispatch queue as a buffered channel
type DispatchQueue struct {
    ch     chan *DispatchItem
    logger *slog.Logger
}

type DispatchItem struct {
    Job         *domain.Job
    HandlerRef  string
    RetryConfig json.RawMessage
}

func NewDispatchQueue(maxDepth int) *DispatchQueue {
    return &DispatchQueue{
        ch: make(chan *DispatchItem, maxDepth),
    }
}

// Push attempts to enqueue a dispatch item. Returns false if queue is full.
func (dq *DispatchQueue) Push(item *DispatchItem) bool {
    select {
    case dq.ch <- item:
        return true
    default:
        return false
    }
}

// Drain reads from the queue and dispatches to the executor.
func (dq *DispatchQueue) Drain(ctx context.Context, dispatcher *dispatch.Dispatcher) {
    for {
        select {
        case <-ctx.Done():
            return
        case item := <-dq.ch:
            dispatcher.Dispatch(ctx, dispatch.DispatchRequest{
                Job:         item.Job,
                HandlerRef:  item.HandlerRef,
                RetryConfig: item.RetryConfig,
            })
        }
    }
}
```

### Pattern 4: Mandatory DB Re-Check Before Dispatch
**What:** Before dispatching a job from the wheel, query the DB to verify the schedule is still active (not paused, cancelled, or deleted). Per-job, not batched, per CONTEXT.md.
**When to use:** Every job that comes out of the wheel's Tick() call, before pushing to dispatch queue.
**Example:**
```go
// ScheduleStateChecker verifies schedule is still dispatchable.
type ScheduleStateChecker interface {
    IsScheduleActive(ctx context.Context, scheduleID string) (bool, error)
}

// In the wheel ticker goroutine:
func (wm *WheelManager) tickAndDispatch(ctx context.Context) {
    entries := wm.wheel.Tick()
    for _, entry := range entries {
        active, err := wm.stateChecker.IsScheduleActive(ctx, entry.ScheduleID)
        if err != nil {
            wm.logger.Error("dispatch re-check failed", "job_id", entry.Job.ID, "error", err)
            continue // Leave job in DB for recovery scanner to pick up
        }
        if !active {
            // Mark as skipped in DB (queryable, not silently dropped)
            wm.markJobSkipped(ctx, entry)
            continue
        }
        wm.dispatchQueue.Push(&DispatchItem{
            Job:         entry.Job,
            HandlerRef:  entry.HandlerRef,
            RetryConfig: entry.RetryConfig,
        })
    }
}
```

### Pattern 5: Partition Rebalance Reconciliation
**What:** When a node gains a new partition (via lease acquisition), it rebuilds the wheel for that partition from DB and reconciles in-flight jobs. A grace period is waited before failing/re-dispatching in-flight jobs from the previous owner.
**When to use:** On partition acquisition callback from the partition manager.
**Example:**
```go
func (wm *WheelManager) OnPartitionAcquired(ctx context.Context, partitionID int) {
    // 1. Create a fresh wheel for this partition
    wheel := NewTimeWheel(time.Now().UTC())

    // 2. Wait grace period before touching in-flight jobs
    select {
    case <-time.After(wm.cfg.RebalanceGracePeriod):
    case <-ctx.Done():
        return
    }

    // 3. Query DB for upcoming jobs in promotion window
    // (same as normal promotion, but also catches anything the old owner promoted)
    entries, _ := wm.store.QueryUpcomingJobs(ctx, partitionID,
        time.Now().UTC(), time.Now().UTC().Add(wm.cfg.LookaheadWindow), 1000)
    for _, e := range entries {
        wheel.Add(e.ToWheelEntry())
    }

    // 4. Reconcile in-flight jobs using existing recovery scanner
    // (RecoveryScanner.ScanPartitions already handles stale running + orphaned queued)
    wm.recoveryScanner.ScanPartitions(ctx, []int{partitionID})

    // 5. Register the wheel
    wm.registerWheel(partitionID, wheel)
}
```

### Anti-Patterns to Avoid
- **Querying DB on every tick:** The entire point of the wheel is to avoid DB queries on the hot path. Only the promoter and the dispatch-time re-check touch DB. The tick itself is pure memory.
- **Single wheel for all partitions:** Each partition must have its own wheel for clean ownership boundaries. A single wheel makes rebalance logic entangled.
- **Batched dispatch-time re-check:** CONTEXT.md explicitly says per-job, not batched. While batching would be more efficient, the user decision is locked.
- **Blocking on dispatch queue full:** If the dispatch queue is full, the wheel ticker should not block. Instead, log a warning and leave the job in DB state for recovery. Metrics track this as tick drift.
- **Modifying the existing Materializer's core loop:** The materializer continues to run its existing DB-polling loop for schedule materialization (occurrence + job creation). The wheel is a new dispatch layer between job creation and execution. Do NOT merge wheel logic into the materializer -- keep them as separate concerns.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Tick timing | Custom timer management | `time.NewTicker(1 * time.Second)` | Go's ticker is precise enough for 1-second resolution; handles drift correction internally |
| Dispatch queue | Mutex-protected ring buffer | `chan *DispatchItem` (buffered) | Go channels provide blocking/select semantics, backpressure, and are race-free by design |
| DB connection pooling | Custom pool | `pgxpool.Pool` (existing) | Already configured with dedicated general pool and lease pool |
| Metric registration | Custom metric system | `prometheus/client_golang` with existing `observability.Registry` | Follows Phase 6 pattern with label allowlist enforcement |
| Misfire policy logic | New misfire engine for rebalance | Existing `scheduler.ApplyMisfirePolicy()` | Already handles all six policies; rebalance reconciliation reuses the same function |
| Recovery scan | Custom rebalance recovery | Existing `dispatch.RecoveryScanner.ScanPartitions()` | Already handles stale running jobs and orphaned queued jobs; extend rather than replace |
| Structured logging | Custom log wrapper | Existing `observability.WithCorrelation()` + `LogFromContext()` | Phase 6 established the pattern; all new code follows it |

**Key insight:** The wheel is a thin in-memory scheduling layer. All durable state (jobs, schedules, occurrences) stays in PostgreSQL. The wheel is ephemeral and always rebuildable from DB. This means the implementation can be simpler than a general-purpose timing wheel library because it does not need persistence, snapshotting, or cross-node replication.

## Common Pitfalls

### Pitfall 1: Minute Boundary Alignment
**What goes wrong:** Jobs scheduled at second 59 of minute N get promoted but the wheel has already advanced past that slot. Or jobs at second 0 of minute N+1 don't get promoted because the promoter ran at second 58 of minute N and the lookahead missed minute N+1.
**Why it happens:** Promotion and tick advancement are asynchronous. The promoter queries DB by time range, and the wheel ticks independently.
**How to avoid:** Promotion window must extend at least one full minute beyond the current wheel's range. With a 2-minute default lookahead, this is already satisfied. Promoter should also re-promote when the wheel advances to a new minute (event-driven by the tick goroutine signaling minute rollover). The wheel should track which minutes have been promoted and skip re-querying them.
**Warning signs:** Jobs fire 1-60 seconds late; `te_due_lag_seconds` metric shows spikes at minute boundaries.

### Pitfall 2: Dispatch Re-Check as Hot-Path Bottleneck
**What goes wrong:** Per-job DB query before dispatch (checking schedule state) adds latency to the hot path, defeating the purpose of the in-memory wheel.
**Why it happens:** Per CONTEXT.md, the re-check is mandatory and per-job. With 1000 QPS, this could mean 1000 DB queries per second just for re-checks.
**How to avoid:** The re-check query must be extremely efficient: a single-column SELECT on schedule_states with a primary key lookup (`WHERE schedule_id = $1`). The PK index makes this sub-millisecond. Consider using `pgxpool`'s prepared statement cache. Also note: most ticks will have far fewer than 1000 jobs (that's peak throughput, not per-tick). At 1-second resolution, a typical tick has 10-50 jobs.
**Warning signs:** Tick drift metric increases; P99 of tick-to-dispatch latency exceeds 100ms.

### Pitfall 3: Rebalance Grace Period Too Short or Too Long
**What goes wrong:** Too short: the previous owner's in-flight jobs haven't finished, causing the new owner to re-dispatch them (double-fire). Too long: jobs are delayed beyond acceptable latency.
**Why it happens:** The grace period must account for the previous owner's shutdown time, network partition detection, and in-flight job completion.
**How to avoid:** Default grace period should be slightly longer than the heartbeat timeout (30s default). A value of 45-60 seconds is reasonable. Make it configurable per CONTEXT.md. The recovery scanner already uses heartbeat-based stale detection, so the grace period primarily prevents premature re-dispatch of still-running jobs.
**Warning signs:** `te_misfire_total` counter spikes during rebalance events; duplicate job executions observed.

### Pitfall 4: Wheel Not Cleared on Partition Loss
**What goes wrong:** Node loses partition ownership but its wheel keeps ticking and dispatching jobs for that partition. The new owner also dispatches, causing double-fire.
**Why it happens:** Partition loss detection is via lease expiry, which is asynchronous. The wheel's tick goroutine may continue running after the lease expires.
**How to avoid:** Before every tick, check that the partition is still owned (via `PartitionOwner.FencingToken()`). If not owned, stop the tick goroutine and clear the wheel. This is the same pattern the current `Materializer.processPartition()` already uses.
**Warning signs:** `te_lease_churn_total` with "expired" action followed by duplicate job executions.

### Pitfall 5: Promotion Deduplication
**What goes wrong:** The same job gets promoted into the wheel multiple times (e.g., on re-promotion after fallback poll), leading to double-dispatch.
**Why it happens:** The promoter re-queries DB periodically, and jobs that were already promoted are still in the query results (their state is still "queued" in DB).
**How to avoid:** Track promoted job IDs in a set per wheel. Before adding to wheel, check if already present. Alternatively, use the job's idempotency key for deduplication. The set is cleared when the wheel is rebuilt (rebalance).
**Warning signs:** Same job_id appears twice in dispatch queue; duplicate run records in DB.

### Pitfall 6: Materializer and Promoter Role Confusion
**What goes wrong:** Developers try to merge the materializer and the promoter into one component, conflating schedule-to-job materialization with job-to-wheel promotion.
**Why it happens:** Both components read from DB and produce outputs for downstream processing.
**How to avoid:** Keep them separate. The **Materializer** transforms schedule definitions into concrete jobs (occurrences + jobs in DB). The **Promoter** reads existing queued jobs from DB and loads them into the in-memory wheel. The Materializer runs its existing tick loop. After creating jobs, it signals the Promoter to pick them up. The two are connected by a notification channel, not by shared code.
**Warning signs:** Single component that both creates jobs and manages wheel slots -- indicates merged concerns.

## Code Examples

### Minute-Bucket Promotion Query
```go
// Query jobs within the promotion window for a given partition.
// The "minute bucket" concept: scheduled_time is already stored at second precision,
// so the promotion query uses a time range (now to now+lookahead).
// The idx_jobs_partition_queued index supports this efficiently.
func (r *pgxPromotionRepository) QueryUpcomingJobs(
    ctx context.Context,
    partitionID int,
    from, to time.Time,
    limit int,
) ([]*PromotionEntry, error) {
    rows, err := r.pool.Query(ctx, `
        SELECT j.job_id, j.tenant_id, j.schedule_id, j.occurrence_id,
               j.scheduled_time, j.handler_ref, j.payload, j.timeout_ms,
               j.idempotency_key, j.partition_id, j.created_at,
               d.retry_config
        FROM jobs j
        JOIN schedule_definitions d ON j.schedule_id = d.schedule_id
        WHERE j.partition_id = $1
          AND j.state = 'queued'
          AND j.scheduled_time >= $2
          AND j.scheduled_time < $3
        ORDER BY j.scheduled_time ASC, j.created_at ASC
        LIMIT $4`,
        partitionID, from, to, limit,
    )
    // ... scan rows into PromotionEntry structs
}
```

### Dispatch-Time Schedule State Check
```go
// IsScheduleActive checks if a schedule is still in active state.
// Single PK lookup -- sub-millisecond with connection pool.
func (r *pgxScheduleStateChecker) IsScheduleActive(
    ctx context.Context,
    scheduleID string,
) (bool, error) {
    var state string
    err := r.pool.QueryRow(ctx, `
        SELECT state FROM schedule_states
        WHERE schedule_id = $1`,
        scheduleID,
    ).Scan(&state)
    if err != nil {
        return false, err
    }
    return state == "active", nil
}
```

### Configuration Addition
```go
// Add to config.Config struct:
type WheelConfig struct {
    PromotionWindow     time.Duration `koanf:"promotion_window"`      // Default: 2m
    DispatchQueueDepth  int           `koanf:"dispatch_queue_depth"`   // Default: 5000
    RebalanceGracePeriod time.Duration `koanf:"rebalance_grace_period"` // Default: 45s
    PromotionPollInterval time.Duration `koanf:"promotion_poll_interval"` // Default: 10s
}

// In config.toml:
// [wheel]
// promotion_window = "2m"
// dispatch_queue_depth = 5000
// rebalance_grace_period = "45s"
// promotion_poll_interval = "10s"
```

### New Prometheus Metrics
```go
// Add to observability/metrics.go:
var (
    // TickDrift tracks how far behind wall-clock the wheel is (seconds).
    TickDrift = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "te_tick_drift_seconds",
        Help: "Seconds the wheel tick is behind wall-clock time",
    }, []string{"partition_id"})

    // WheelSize tracks number of entries in the wheel per partition.
    WheelSize = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "te_wheel_size",
        Help: "Number of entries in the per-partition memory wheel",
    }, []string{"partition_id"})

    // PromotionLatency tracks how long promotion queries take.
    PromotionLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "te_promotion_latency_seconds",
        Help:    "Time taken to promote DB jobs into memory wheel",
        Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
    }, []string{"partition_id"})

    // DispatchRecheckSkipped counts jobs skipped at dispatch time due to paused/cancelled.
    DispatchRecheckSkipped = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_dispatch_recheck_skipped_total",
        Help: "Jobs skipped at dispatch time because schedule was no longer active",
    }, []string{"tenant_id"})
)
```

### Wheel Manager Tick Goroutine
```go
// RunTick runs the 1-second tick goroutine for a partition.
func (wm *WheelManager) RunTick(ctx context.Context, partitionID int) {
    ticker := time.NewTicker(1 * time.Second)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case tickTime := <-ticker.C:
            // Check partition still owned
            if _, ok := wm.owner.FencingToken(partitionID); !ok {
                wm.logger.Info("partition no longer owned, stopping tick",
                    "partition_id", partitionID)
                return
            }

            wheel := wm.getWheel(partitionID)
            if wheel == nil {
                continue
            }

            entries := wheel.Tick()

            // Track tick drift
            drift := time.Since(tickTime).Seconds()
            observability.TickDrift.WithLabelValues(
                fmt.Sprintf("%d", partitionID)).Set(drift)

            // Dispatch all entries before advancing (per CONTEXT.md)
            for _, entry := range entries {
                wm.dispatchEntry(ctx, entry, partitionID)
            }

            // Update wheel size metric
            observability.WheelSize.WithLabelValues(
                fmt.Sprintf("%d", partitionID)).Set(float64(wheel.Size()))
        }
    }
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| DB polling every tick (current) | Two-tier: DB for truth, memory wheel for dispatch | Phase 7 | Eliminates DB queries from hot path; dispatch becomes O(1) per tick |
| Direct materializer-to-dispatcher handoff | Materializer -> DB -> Promoter -> Wheel -> Dispatch Queue -> Dispatcher | Phase 7 | Decouples materialization from execution timing; enables Phase 8 WebSocket integration |
| Recovery scanner handles orphaned jobs | Recovery scanner + wheel rebuild on rebalance | Phase 7 | Faster partition takeover; jobs continue from wheel state rather than waiting for recovery scan interval |

**Deprecated/outdated:**
- The current `Materializer.processPartition()` approach of querying `schedule_states` every tick and directly dispatching is replaced by the promotion pipeline. However, the Materializer itself (computing occurrences, creating jobs) is NOT deprecated -- it continues to run alongside the wheel. The materializer creates jobs in DB; the promoter loads them into the wheel; the wheel dispatches them.

## Open Questions

1. **DB migration for minute-bucket optimization**
   - What we know: TWHL-02 mentions "indexed column for efficient promotion queries." The existing `idx_jobs_partition_queued` index on `(partition_id, scheduled_time) WHERE state = 'queued'` already supports the promotion query efficiently.
   - What's unclear: Whether an additional composite index or a materialized `minute_bucket` column is needed. The current index should suffice for the promotion query (`WHERE partition_id = $1 AND state = 'queued' AND scheduled_time >= $2 AND scheduled_time < $3`).
   - Recommendation: Start with the existing index. Add a dedicated index only if EXPLAIN ANALYZE shows sequential scans during promotion. The term "minute-bucket" in the requirements describes a conceptual grouping (jobs within the same minute), not necessarily a physical DB column.

2. **Materializer modification scope**
   - What we know: The materializer must notify the promoter when new jobs are created. Currently it calls `m.dispatcher.Dispatch()` directly after commit.
   - What's unclear: Whether the materializer should stop calling the dispatcher directly (jobs only flow through the wheel) or whether both paths should coexist (direct dispatch for immediately-due jobs, wheel for upcoming jobs).
   - Recommendation: Replace the direct dispatch path entirely. All jobs flow through the wheel. The materializer creates jobs in DB, signals the promoter, and the promoter loads them into the wheel for dispatch. This ensures uniform dispatch-time re-check and avoids the dual-path complexity.

3. **Partition lifecycle hooks**
   - What we know: The partition `Manager` currently has `OwnedPartitions()`, `FencingToken()`, and `OnStaleToken()`. There is no callback for "partition acquired" or "partition lost."
   - What's unclear: How to trigger wheel creation/destruction when partition ownership changes.
   - Recommendation: Add a `PartitionChangeListener` callback interface to the partition Manager. When the Manager acquires or loses a partition in its `renewCycle()` or `acquireTargetPartitions()`, it calls the listener. The WheelManager implements this interface to create/destroy per-partition wheels and promoters.

## Sources

### Primary (HIGH confidence)
- Codebase analysis: `internal/scheduler/materializer.go`, `internal/dispatch/dispatcher.go`, `internal/partition/manager.go`, `internal/config/config.go` -- verified current architecture and interfaces
- Codebase analysis: `internal/repository/job.go`, `internal/repository/occurrence.go` -- verified existing DB queries and indexes
- Codebase analysis: `internal/storage/migrations/*.sql` -- verified table schemas and index coverage
- Codebase analysis: `internal/observability/metrics.go` -- verified metric registration pattern and label allowlist
- Codebase analysis: `cmd/tick-engine/main.go` -- verified component wiring and shutdown order

### Secondary (MEDIUM confidence)
- [Hashed and Hierarchical Timing Wheels (Paul Cavallaro)](https://paulcavallaro.com/blog/hashed-and-hierarchical-timing-wheels/) -- timing wheel algorithm theory
- [Ratas - A hierarchical timer wheel](https://www.snellman.net/blog/archive/2016-07-27-ratas-hierarchical-timer-wheel/) -- practical implementation considerations
- [Original paper: Hashed and Hierarchical Timing Wheels (Varghese & Lauck, SOSP 1987)](https://www.cs.columbia.edu/~nahum/w6998/papers/sosp87-timing-wheels.pdf) -- foundational algorithm
- [RussellLuo/timingwheel (Go implementation)](https://github.com/RussellLuo/timingwheel) -- Go reference implementation (not used directly; our simpler use case doesn't need hierarchical tiers)

### Tertiary (LOW confidence)
- [In-Depth Analysis of the Timing Wheel Scheduling Algorithm](https://www.oreateai.com/blog/indepth-analysis-of-the-timing-wheel-scheduling-algorithm/d038d1a90b316327501cb38428f066a9) -- general overview
- [Channel-based ring buffer in Go (Tanzu)](https://tanzu.vmware.com/content/blog/a-channel-based-ring-buffer-in-go) -- dispatch queue implementation reference

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- No new dependencies needed; all patterns use Go stdlib + existing project libraries. Verified against codebase.
- Architecture: HIGH -- Clear separation between materializer (job creation), promoter (DB-to-wheel), wheel (in-memory dispatch), and dispatch queue (wheel-to-executor). Each component has a well-defined interface.
- Pitfalls: HIGH -- Identified from analysis of the specific codebase constraints (per-job re-check, FIFO ordering, minute boundary alignment) and general timing wheel literature.

**Research date:** 2026-02-25
**Valid until:** 2026-03-25 (stable domain; no external library version sensitivity)
