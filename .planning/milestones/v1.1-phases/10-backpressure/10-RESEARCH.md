# Phase 10: Backpressure - Research

**Researched:** 2026-02-26
**Domain:** Backpressure / load shedding / hysteresis-based throttling in Go scheduler systems
**Confidence:** HIGH

## Summary

Phase 10 introduces backpressure at two control points in the existing tick-engine pipeline: (1) the Materializer suppresses job creation when a tenant's queue depth exceeds a configurable high-water mark, and (2) the dispatch path (hub + drain goroutine) stops routing hints to executors that report full capacity via heartbeat acks. Both mechanisms use hysteresis (dual high/low water thresholds with minimum hold time) to prevent oscillation.

The existing codebase provides strong integration points. The Materializer already increments `QueueDepth` per tenant when creating jobs (materializer.go:274), and the Dispatcher/wsResultHandler already decrement it on terminal states. The ExecutorHub already tracks `conn.inflight` and `conn.maxConc` per executor and skips full executors in `routeHint()`. The primary new work is: (a) a `BackpressureMonitor` that maintains per-tenant hysteresis state machines keyed by tenant ID, (b) a queue-depth checking hook called in `processSchedule()` before job creation, (c) extending `HintAckMessage` or `RegisterMessage` to carry executor capacity slots, and (d) new Prometheus metrics (gauges, counters, histogram) for backpressure state.

**Primary recommendation:** Implement backpressure as a single new `internal/backpressure` package containing the hysteresis state machine and per-tenant monitors. Integrate into the Materializer via a new interface (`QueueDepthChecker`) and into the dispatch path via the existing `routeHint()` capacity check plus a new `ExecutorCapacityTracker` that enriches heartbeat ack data.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Materializer skips materialization when a tenant exceeds its queue depth threshold -- does not create the job row
- Suppressed occurrences are naturally retried on the next tick when the wheel re-checks
- If an occurrence's due window passes while suppressed, it follows the schedule's existing misfire policy (skip, fire-once, etc.)
- On the dispatch side, jobs targeting a full executor stay queued; scheduler tries other available executors first, jobs wait if all executors are full
- Both per-tenant and global system-wide ceilings: per-tenant thresholds prevent noisy neighbors, global ceiling protects the system if many tenants spike simultaneously
- Per-tenant: 1000 high-water (activate backpressure), 500 low-water (deactivate)
- Global system-wide ceiling: 10,000 total queued jobs across all tenants
- Minimum hold time: 10 seconds -- backpressure stays active for at least 10 seconds after activation even if queue drops below low-water
- Tenants can override default thresholds with custom high/low water marks (per-tenant configuration)
- Executor capacity defined as concurrent job slots (max number of simultaneous jobs)
- Default max slots per executor: 50
- Executors report capacity (current in-flight count and max slots) in heartbeat acks -- no new message type needed
- If scheduler hasn't received a recent heartbeat from an executor, treat it as full (no dispatch) -- conservative approach, existing reconnect logic handles recovery
- Prometheus gauges for current backpressure state per tenant (0/1), per-executor available_slots and max_slots
- Prometheus counters for total suppression events
- Prometheus histogram for backpressure duration
- Structured log lines when backpressure activates/deactivates per tenant (tenant_id, queue depth, threshold values)
- Individual suppression events logged with full correlation: tenant_id, schedule_id, occurrence time, current queue depth
- All backpressure logs use existing WithCorrelation patterns from Phase 6/9.1

### Claude's Discretion
- Exact hysteresis state machine implementation
- How queue depth is queried (cached count vs live query)
- Executor selection algorithm when multiple executors have capacity
- Integration approach with existing materializer and dispatcher code

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| BKPR-01 | Materializer checks per-tenant queue depth before creating jobs and throttles above threshold | Materializer.processSchedule() has clear injection point before job creation loop (line 247); QueueDepth gauge already maintained per tenant; new BackpressureMonitor.ShouldSuppress(tenantID) call before buildJob |
| BKPR-02 | Scheduler tracks executor capacity via WebSocket heartbeat acks and suppresses dispatch when full | ExecutorHub.routeHint() already skips executors at maxConc (line 467); HintAckMessage extended with in-flight/max fields; hub event loop updates capacity map; stale heartbeat = treat as full |
| BKPR-03 | Hysteresis-based backpressure with dual thresholds (high/low water) and minimum hold time | Pure state machine: states {Normal, Active}; transitions driven by queue depth comparisons and time.Since(activatedAt) >= holdTime; testable in isolation |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| prometheus/client_golang | v1.21.1 | Backpressure metrics (gauges, counters, histogram) | Already used across all phases; label allowlist enforced |
| log/slog | stdlib | Structured correlation logging for backpressure events | Already used via WithCorrelation/LogFromContext pattern |
| sync | stdlib | Mutex protection for per-tenant state map | Hysteresis state machine accessed from materializer tick loop |
| time | stdlib | Minimum hold time enforcement, stale heartbeat detection | time.Since for hold-time checks, time.Now for timestamps |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| encoding/json | stdlib | Parse per-tenant backpressure config from Tenant.Config JSONB | When loading custom thresholds for a tenant |
| sync/atomic | stdlib | Global queue depth counter if using cached approach | Fast path: atomic load in materializer hot loop |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| In-process per-tenant state map | Shared Redis counters | Adds operational dependency; not needed since materializer is partition-bound |
| Live DB query for queue depth | Cached Prometheus gauge value | Cache is cheaper but may be stale; see Architecture Patterns for recommendation |
| Per-message capacity in HintAck | New dedicated capacity message type | CONTEXT.md explicitly says "no new message type needed"; extend existing ack |

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── backpressure/          # NEW: hysteresis state machine + monitor
│   ├── monitor.go         # BackpressureMonitor: per-tenant + global state
│   ├── monitor_test.go    # Unit tests for hysteresis transitions
│   ├── config.go          # BackpressureConfig with defaults
│   └── config_test.go     # Config validation tests
├── scheduler/
│   └── materializer.go    # MODIFIED: inject QueueDepthChecker call
├── wsconn/
│   ├── hub.go             # MODIFIED: track last-heartbeat time, capacity from acks
│   └── messages.go        # MODIFIED: add capacity fields to HintAckMessage
├── config/
│   └── config.go          # MODIFIED: add Backpressure config section
├── domain/
│   └── tenant.go          # MODIFIED: add backpressure thresholds to TenantQuotaConfig
└── observability/
    └── metrics.go         # MODIFIED: add backpressure metrics
```

### Pattern 1: Hysteresis State Machine
**What:** A state machine with two states (Normal, Active) and guarded transitions using dual thresholds plus a minimum hold time. Prevents oscillation ("flapping") when queue depth hovers near a single threshold.
**When to use:** Any time a binary on/off decision is driven by a metric that can fluctuate rapidly.
**Implementation:**

```go
// internal/backpressure/monitor.go

type State int

const (
    StateNormal State = iota
    StateActive
)

type TenantState struct {
    state       State
    activatedAt time.Time
    // Cached thresholds (from tenant config or defaults)
    highWater   int
    lowWater    int
}

type BackpressureMonitor struct {
    mu          sync.Mutex
    tenants     map[string]*TenantState  // tenantID -> state
    defaults    BackpressureConfig
    depthQuery  QueueDepthQuerier        // interface for getting current depth
}

// ShouldSuppress returns true if the tenant's backpressure is active.
// Called by Materializer.processSchedule() BEFORE creating jobs.
// This method also evaluates transitions.
func (m *BackpressureMonitor) ShouldSuppress(tenantID string) (bool, int) {
    m.mu.Lock()
    defer m.mu.Unlock()

    ts := m.getOrCreate(tenantID)
    depth := m.currentDepth(tenantID) // query or cache lookup

    switch ts.state {
    case StateNormal:
        if depth >= ts.highWater {
            ts.state = StateActive
            ts.activatedAt = time.Now()
            // Log + metric: activation
            return true, depth
        }
        return false, depth
    case StateActive:
        holdElapsed := time.Since(ts.activatedAt) >= m.defaults.MinHoldTime
        if depth <= ts.lowWater && holdElapsed {
            ts.state = StateNormal
            // Log + metric: deactivation
            return false, depth
        }
        return true, depth
    }
    return false, depth
}
```

### Pattern 2: Queue Depth Querying Strategy (Claude's Discretion)
**What:** How to determine current per-tenant queue depth efficiently.
**Recommendation: Read from Prometheus QueueDepth gauge (cached approach).**

Rationale:
- The QueueDepth gauge is already maintained: incremented in materializer.go:274, decremented in dispatcher.go:515/683 and wsResultHandler.
- Reading the gauge value is O(1) -- no DB query needed on the hot path.
- The gauge may be slightly stale (increments lag behind DB commits), but this is acceptable for backpressure decisions: a few extra jobs created during the race are harmless; the next tick self-corrects.
- Alternative (live DB query: `SELECT COUNT(*) FROM jobs WHERE tenant_id = $1 AND state IN ('queued','pending_deps')`) adds per-schedule DB round-trip to every materializer tick. With 100+ schedules per tick, this is expensive.

**Implementation:** Use `prometheus.GaugeVec.WithLabelValues(tenantID).Get()` -- but note that prometheus client_golang does not expose a direct `Get()` on GaugeVec. The standard approach is to maintain a parallel `sync.Map` or `map[string]*atomic.Int64` that shadows the gauge. The gauge is set from this counter.

```go
// QueueDepthTracker maintains an in-memory counter per tenant.
// It is the source of truth for backpressure decisions.
// The Prometheus gauge is SET from this counter (not the other way around).
type QueueDepthTracker struct {
    counts sync.Map // tenantID -> *atomic.Int64
}

func (t *QueueDepthTracker) Inc(tenantID string) int64 {
    counter := t.getOrCreate(tenantID)
    newVal := counter.Add(1)
    observability.QueueDepth.WithLabelValues(tenantID).Set(float64(newVal))
    return newVal
}

func (t *QueueDepthTracker) Dec(tenantID string) int64 {
    counter := t.getOrCreate(tenantID)
    newVal := counter.Add(-1)
    if newVal < 0 {
        counter.Store(0)
        newVal = 0
    }
    observability.QueueDepth.WithLabelValues(tenantID).Set(float64(newVal))
    return newVal
}

func (t *QueueDepthTracker) Get(tenantID string) int64 {
    counter := t.getOrCreate(tenantID)
    return counter.Load()
}
```

This replaces the current direct `.Inc()`/`.Dec()` calls on `QueueDepth` gauge with calls through the tracker. The tracker is shared between materializer and dispatcher via dependency injection.

### Pattern 3: Executor Capacity via Heartbeat Acks
**What:** Extend `HintAckMessage` (or use the existing pong handler) to carry current in-flight count and max slots.
**Recommendation:** Extend `HintAckMessage` with optional capacity fields. The executor already sends hint acks; adding two int fields is zero additional messages.

```go
// Extended HintAckMessage in messages.go
type HintAckMessage struct {
    HintID     string `json:"hint_id"`
    Status     string `json:"status"`
    InFlight   int    `json:"in_flight,omitempty"`   // Current active job count on executor
    MaxSlots   int    `json:"max_slots,omitempty"`   // Max concurrent capacity
}
```

The hub already processes HintAcks in `handleHintAck()`. Add capacity tracking:
- Update a per-executor `lastCapacityReport` timestamp + values in the hub's executor map.
- In `routeHint()`, prefer executors with `InFlight < MaxSlots` and use `InFlight/MaxSlots` ratio for least-loaded selection.
- If `time.Since(lastCapacityReport) > staleThreshold`, treat executor as full.

### Pattern 4: Global System-Wide Ceiling
**What:** A single atomic counter tracking total queued jobs across all tenants. Checked in the materializer alongside the per-tenant check.
**Implementation:** The QueueDepthTracker maintains a global atomic counter that is incremented/decremented alongside per-tenant counters.

```go
type QueueDepthTracker struct {
    counts sync.Map        // tenantID -> *atomic.Int64
    global atomic.Int64    // total across all tenants
}
```

### Pattern 5: Integration with Materializer
**What:** The materializer checks backpressure BEFORE the job creation loop, at the schedule level.
**Where:** In `processSchedule()`, after computing occurrences but before beginning the transaction.

```go
func (m *Materializer) processSchedule(...) error {
    // ... compute occurrences ...

    // Backpressure check: if active for this tenant, suppress materialization.
    if m.bpMonitor != nil {
        suppressed, depth := m.bpMonitor.ShouldSuppress(def.TenantID.String())
        if suppressed {
            logger.Info("materialization suppressed by backpressure",
                "tenant_id", def.TenantID.String(),
                "schedule_id", def.ID.String(),
                "queue_depth", depth,
            )
            observability.BackpressureSuppressions.WithLabelValues(def.TenantID.String()).Inc()
            return nil  // Skip this schedule; next tick re-evaluates
        }
    }

    // ... proceed with transaction, job creation ...
}
```

The check is per-schedule, not per-occurrence. This means if backpressure is active, the entire schedule's occurrences are suppressed for this tick. This is simpler and more effective than per-occurrence suppression.

### Anti-Patterns to Avoid
- **Blocking the materializer tick loop on DB queries:** Never add a synchronous COUNT query per schedule. Use the in-memory tracker instead.
- **Single threshold without hysteresis:** A single threshold causes rapid on/off switching ("flapping") when load hovers near the threshold. Always use dual thresholds.
- **Per-occurrence suppression decisions:** Checking backpressure per occurrence within a schedule's batch adds complexity for no benefit. Suppress at the schedule level.
- **Modifying existing QueueDepth gauge semantics:** The gauge currently tracks "approximate queued jobs." Keep this semantic; the new tracker is the authoritative source, the gauge reflects it.
- **Tight coupling between backpressure and misfire policy:** CONTEXT.md says suppressed occurrences "follow the schedule's existing misfire policy" when their window passes. Do NOT override misfire policy -- just skip materialization and let the next tick handle it naturally.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Prometheus metric registration | Custom metric wrapper | `observability.Registry.MustRegister()` with te_ prefix and allowlist | Existing validation prevents cardinality explosion |
| Config loading with env overrides | Custom config parser | `config.Load()` with koanf TOML + TICK_ env vars | Established pattern across all phases |
| Per-tenant config parsing | Custom JSONB parser | `domain.ParseQuotaConfig()` extended with backpressure fields | Existing pattern with zero-value defaults |
| Structured logging | Raw slog calls | `observability.WithCorrelation()` + `observability.LogFromContext()` | Phase 6/9.1 correlation pattern; CI check enforces no bare slog |
| Executor routing | Custom load balancer | Extend existing `routeHint()` least-loaded selection | Already implements the core algorithm |

**Key insight:** The existing codebase already implements 70% of what backpressure needs. The QueueDepth gauge, executor capacity tracking, least-loaded routing, and correlation logging are all in place. Phase 10 adds the hysteresis decision layer and integrates it at the right hook points.

## Common Pitfalls

### Pitfall 1: Prometheus Gauge Drift
**What goes wrong:** The in-memory QueueDepth counter drifts from actual DB state over time due to missed decrements (process crash between DB commit and gauge update), double increments on retry, or partitions being rebalanced.
**Why it happens:** The gauge is an approximation maintained by separate increment/decrement code paths across materializer, dispatcher, and wsResultHandler.
**How to avoid:** Convergence on restart: when a node starts (or acquires a partition), query `SELECT tenant_id, COUNT(*) FROM jobs WHERE state IN ('queued','pending_deps') AND partition_id = ANY($1) GROUP BY tenant_id` and reset the tracker counters. This ensures eventual convergence.
**Warning signs:** Backpressure activating for tenants with few actual queued jobs, or never deactivating for tenants that have drained.

### Pitfall 2: Label Cardinality for Backpressure Metrics
**What goes wrong:** Adding `schedule_id` as a label on backpressure counters creates O(tenants * schedules) time series.
**Why it happens:** Over-instrumentation. The suppression counter does not need schedule_id because the per-tenant granularity is sufficient for alerting.
**How to avoid:** Use only `tenant_id` as the variable label on backpressure metrics. Log individual suppressions with schedule_id for debugging, but don't put it in Prometheus labels. Also verify new labels are in the `AllowedLabels` allowlist.
**Warning signs:** Prometheus scrape timeouts or high memory usage.

### Pitfall 3: Stale Executor Capacity Causing Job Starvation
**What goes wrong:** An executor crashes but its last reported capacity showed "plenty of room." The hub routes hints to it, they time out, and no other executor gets the work.
**Why it happens:** Capacity data from heartbeat acks becomes stale after executor disconnection.
**How to avoid:** CONTEXT.md already specifies: "If scheduler hasn't received a recent heartbeat from an executor, treat it as full." Track `lastAckTime` per executor in the hub. If `time.Since(lastAckTime) > 2 * pingInterval`, treat as full. The existing pong-based liveness detection + grace period handles disconnection; capacity staleness is an additional check.
**Warning signs:** Jobs staying queued despite seemingly available executors.

### Pitfall 4: Hold Time Preventing Recovery
**What goes wrong:** Backpressure activates, the tenant drains quickly (within seconds), but the 10-second hold time keeps suppressing new materializations, causing schedule delays.
**Why it happens:** The hold time is necessary to prevent oscillation, but if set too long relative to drain rate, it delays recovery.
**How to avoid:** The 10-second default is deliberate and correct for the 1-second materializer tick cycle. Document that the hold time should be >= 5x the tick interval. The alternative (no hold time) causes severe oscillation: activate -> suppress -> depth drops -> deactivate -> materialize -> depth spikes -> activate -> ... repeating every tick.
**Warning signs:** Schedules consistently firing 10-15 seconds late for tenants that briefly spike.

### Pitfall 5: Global Ceiling Blocking Healthy Tenants
**What goes wrong:** The global 10,000-job ceiling activates because one tenant has 9,500 jobs queued, but ALL tenants get suppressed even though 499 others are healthy.
**Why it happens:** The global ceiling is evaluated before per-tenant checks.
**How to avoid:** Check both: (1) per-tenant threshold for the specific tenant, AND (2) global ceiling. Only suppress the tenant being materialized. The global ceiling prevents the materializer from creating new jobs for ANY tenant, but the per-tenant threshold provides the first line of defense. A tenant at 1 queued job should not be suppressed just because the global total is high -- but if the global ceiling is breached, all materialization pauses to protect the system.
**Warning signs:** Low-volume tenants experiencing delays during a different tenant's spike.

## Code Examples

### Example 1: BackpressureConfig in config.go
```go
// BackpressureConfig holds backpressure settings.
type BackpressureConfig struct {
    PerTenantHighWater int           `koanf:"per_tenant_high_water"` // Default: 1000
    PerTenantLowWater  int           `koanf:"per_tenant_low_water"`  // Default: 500
    GlobalCeiling      int           `koanf:"global_ceiling"`        // Default: 10000
    MinHoldTime        time.Duration `koanf:"min_hold_time"`         // Default: 10s
}
```

### Example 2: Extend TenantQuotaConfig for per-tenant overrides
```go
// In domain/tenant.go -- extend existing TenantQuotaConfig
type TenantQuotaConfig struct {
    MaxSchedules            int     `json:"max_schedules"`
    MaxConcurrentJobs       int     `json:"max_concurrent_jobs"`
    QPSLimit                float64 `json:"qps_limit"`
    QPSBurst                int     `json:"qps_burst"`
    BackpressureHighWater   int     `json:"backpressure_high_water"`  // 0 = use system default
    BackpressureLowWater    int     `json:"backpressure_low_water"`   // 0 = use system default
}
```

### Example 3: New Prometheus Metrics
```go
// In observability/metrics.go -- Phase 10 additions

// BackpressureActive tracks whether backpressure is currently active per tenant (0/1).
BackpressureActive = prometheus.NewGaugeVec(prometheus.GaugeOpts{
    Name: "te_backpressure_active",
    Help: "Whether backpressure is currently active per tenant (0=normal, 1=active)",
}, []string{"tenant_id"})

// BackpressureSuppressions counts total materialization suppression events.
BackpressureSuppressions = prometheus.NewCounterVec(prometheus.CounterOpts{
    Name: "te_backpressure_suppressions_total",
    Help: "Total materialization suppression events due to backpressure",
}, []string{"tenant_id"})

// BackpressureDuration tracks how long backpressure stays active per activation.
BackpressureDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
    Name:    "te_backpressure_duration_seconds",
    Help:    "Duration of backpressure activation periods",
    Buckets: []float64{10, 30, 60, 120, 300, 600, 1800, 3600},
})

// ExecutorAvailableSlots tracks available job slots per executor.
ExecutorAvailableSlots = prometheus.NewGaugeVec(prometheus.GaugeOpts{
    Name: "te_executor_available_slots",
    Help: "Available job slots per connected executor",
}, []string{"component"})

// ExecutorMaxSlots tracks maximum job slots per executor.
ExecutorMaxSlots = prometheus.NewGaugeVec(prometheus.GaugeOpts{
    Name: "te_executor_max_slots",
    Help: "Maximum job slots per connected executor",
}, []string{"component"})
```

Note: `ExecutorAvailableSlots` and `ExecutorMaxSlots` use `component` label (which is in the allowlist) rather than `executor_id` (which is NOT in the allowlist and would be high-cardinality). The component label can carry the executor_id value for a limited fleet. Alternatively, if executor-level granularity is needed, `executor_id` must be added to `AllowedLabels`. This is a planner decision.

### Example 4: Materializer Integration Point
```go
// QueueDepthChecker is called by the materializer before job creation.
// Returns (shouldSuppress, currentDepth).
type QueueDepthChecker interface {
    ShouldSuppress(tenantID string) (bool, int)
}

// In Materializer struct, add:
// bpChecker QueueDepthChecker // Optional: nil-safe for backward compatibility
```

### Example 5: Executor Capacity in HintAck Processing
```go
func (h *ExecutorHub) handleHintAck(conn *ExecutorConn, ack *HintAckMessage) {
    // Existing logic...

    // Update capacity tracking from ack (new fields).
    if ack.MaxSlots > 0 {
        conn.maxConc = ack.MaxSlots     // Update from reported capacity
        conn.inflight = ack.InFlight    // Sync inflight from executor's view
        conn.lastCapacityAt = time.Now()

        // Update executor capacity metrics.
        available := ack.MaxSlots - ack.InFlight
        if available < 0 { available = 0 }
        observability.ExecutorAvailableSlots.WithLabelValues(conn.executorID).Set(float64(available))
        observability.ExecutorMaxSlots.WithLabelValues(conn.executorID).Set(float64(ack.MaxSlots))
    }
}
```

### Example 6: Migration for Queue Depth Index
```sql
-- Add partial index for efficient per-tenant queue depth counting
-- Used by convergence query on startup/rebalance
CREATE INDEX idx_jobs_tenant_queued
    ON jobs (tenant_id)
    WHERE state IN ('queued', 'pending_deps');
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Direct QueueDepth gauge Inc/Dec | QueueDepthTracker with atomic counters + gauge sync | Phase 10 | Enables fast reads for backpressure decisions |
| routeHint uses hub-tracked inflight only | routeHint uses executor-reported capacity from acks | Phase 10 | More accurate capacity picture from executor's perspective |
| No materialization throttling | Per-tenant + global hysteresis-based suppression | Phase 10 | Prevents queue explosion under load |

**Deprecated/outdated:**
- Nothing deprecated; Phase 10 extends existing patterns without breaking changes.

## Open Questions

1. **Executor capacity metric labels**
   - What we know: CONTEXT.md specifies "per-executor available_slots and max_slots" gauges. The current AllowedLabels does not include `executor_id`.
   - What's unclear: Whether to add `executor_id` to AllowedLabels or use a different labeling strategy.
   - Recommendation: Add `executor_id` to AllowedLabels. Executor count is bounded (typically < 100), so cardinality is low. This is the cleanest approach and matches the CONTEXT.md requirement for "per-executor" metrics.

2. **Queue depth convergence timing**
   - What we know: The in-memory tracker needs periodic convergence with DB to prevent drift.
   - What's unclear: Exact frequency and trigger for convergence queries.
   - Recommendation: Converge on partition acquisition (already happens in `OnPartitionAcquired`). Additionally, run a convergence sweep every 5 minutes as a background goroutine. This is sufficient for backpressure accuracy.

3. **Global ceiling scope**
   - What we know: CONTEXT.md says "10,000 total queued jobs across all tenants."
   - What's unclear: Whether this is per-node (this scheduler instance) or cluster-wide.
   - Recommendation: Per-node, since each scheduler instance only materializes for its owned partitions. The materializer tick loop only processes owned partitions, so the local tracker naturally scopes to this node's portion. This avoids cluster-wide coordination complexity.

## Sources

### Primary (HIGH confidence)
- Codebase analysis: `internal/scheduler/materializer.go` -- materializer loop, processSchedule hook point, QueueDepth gauge usage
- Codebase analysis: `internal/wsconn/hub.go` -- executor tracking, routeHint capacity check, inflight counting
- Codebase analysis: `internal/observability/metrics.go` -- existing metric patterns, label allowlist
- Codebase analysis: `internal/config/config.go` -- configuration pattern with koanf
- Codebase analysis: `internal/domain/tenant.go` -- TenantQuotaConfig JSONB extension pattern
- Codebase analysis: `internal/dispatch/dispatcher.go` -- QueueDepth decrement paths, CompletionHook pattern
- CONTEXT.md decisions -- all threshold defaults, capacity model, operator visibility requirements

### Secondary (MEDIUM confidence)
- `.planning/research/ARCHITECTURE.md` section 6.2-6.3 -- v1.1 backpressure design vision (pre-implementation)
- `.planning/research/FEATURES.md` F-BP-3, F-BP-4 -- backpressure feature specs

### Tertiary (LOW confidence)
- None -- all findings verified from codebase analysis and project documentation.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- no new libraries needed; all patterns exist in codebase
- Architecture: HIGH -- clear injection points identified in materializer and hub; hysteresis is a well-understood pattern
- Pitfalls: HIGH -- identified from actual codebase analysis (gauge drift, cardinality, stale capacity)

**Research date:** 2026-02-26
**Valid until:** 2026-03-28 (stable domain, 30 days)
