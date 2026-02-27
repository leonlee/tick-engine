# Phase 13: Backpressure & Metrics Wiring - Research

**Researched:** 2026-02-27
**Domain:** Production wiring of existing backpressure components + metrics label fix
**Confidence:** HIGH

## Summary

Phase 13 is a pure integration/wiring phase. All backpressure components (`QueueDepthTracker`, `BackpressureMonitor`, `BackpressureConfig`) were built in Phase 10 and are fully tested. The materializer already has nil-safe fields (`bpChecker`, `depthTracker`) that accept these components -- currently both are passed as `nil` in `main.go` (line 417). The work is surgical: instantiate the components in main.go, pass them to the materializer, wire the wsResultHandler to decrement queue depth with the correct tenant_id, add env var overrides with a kill switch, and make the hub's dispatch routing skip full executors.

The codebase is well-structured for this work. The materializer's `ShouldSuppress` path (materializer.go:227-234) and `depthTracker.Inc` path (materializer.go:297-301) are already coded and guarded by nil checks. The wsResultHandler (main.go:60-103) currently decrements QueueDepth with an empty string label (`""`) on line 82 -- this is the OBSV-03 bug. The in-process dispatcher correctly uses `job.TenantID.String()` (dispatcher.go:515, 683).

**Primary recommendation:** This phase requires 2 plans: (1) env var parsing + component instantiation in main.go + kill switch, and (2) tenant_id resolution in wsResultHandler + capacity-aware dispatch routing in hub.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Keep all existing code defaults: highWater=1000, lowWater=500, globalCeiling=10000, minHoldTime=10s
- Suppression behavior: log + metric increment only (no events, no additional side effects)
- Next tick re-evaluates automatically -- simple and predictable
- Add env var support with TICK_BP_ prefix: TICK_BP_HIGH_WATER, TICK_BP_LOW_WATER, TICK_BP_GLOBAL_CEILING, TICK_BP_HOLD_TIME
- Missing env vars silently fall back to defaults
- Log one INFO line at startup showing all active BP thresholds (whether from env or defaults)
- Add TICK_BP_ENABLED kill switch (default true). When false, pass nil to Materializer -- same as current behavior, useful for debugging
- Add tenant_id field to ResultMessage struct
- Hub injects tenant_id server-side from its existing hint tracking map (hintTenants) -- no executor-side changes needed
- If hub can't find tenant_id for a result (tracking map evicted): fall back to empty string + log a warning
- Result handler should call depthTracker.Dec(tenantID) when tracker is wired (symmetric with materializer's Inc() path)
- When tracker is nil, fall back to raw gauge decrement (preserving current behavior)
- BackpressureMonitor decisions based on queue depth only -- executor capacity influence deferred to v1.2 (BKPR-04/05)
- Per-executor metrics (te_executor_available_slots, te_executor_max_slots) are sufficient -- no aggregate gauge needed
- Hub's dispatch should skip executors with zero available slots (InFlight >= MaxSlots when MaxSlots > 0) -- satisfies BKPR-02 "suppresses dispatch when full"
- If ALL connected executors are full: skip dispatch entirely, let next tick retry -- job stays queued, natural backpressure

### Claude's Discretion
- Exact wiring order in main.go (construction sequence)
- Error handling for invalid env var values (parse errors)
- Whether to add a helper function for env var parsing or inline it
- Test structure and coverage approach

### Deferred Ideas (OUT OF SCOPE)
- Executor capacity influencing BackpressureMonitor decisions -- BKPR-04/05 in v1.2
- WebSocket-level backpressure signaling to executors -- BKPR-05 in v1.2
- Aggregate te_executor_total_available_slots gauge -- can add if Grafana aggregation proves insufficient
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| BKPR-01 | Materializer checks per-tenant queue depth before creating jobs and throttles above threshold | Materializer already has nil-safe `bpChecker` field (materializer.go:85); `ShouldSuppress` path coded (materializer.go:227-234). Wire `NewBackpressureMonitor()` in main.go and pass to `NewMaterializer()` as non-nil bpChecker. |
| BKPR-02 | Scheduler tracks executor capacity via WebSocket heartbeat acks and suppresses dispatch when full | Hub's `routeHint` (hub.go:474-503) already skips executors at capacity (`conn.inflight >= conn.maxConc`). Additionally need to skip executors where InFlight >= MaxSlots when MaxSlots > 0 per CONTEXT.md decision. Hub already receives InFlight/MaxSlots in HintAckMessage (hub.go:376-387). |
| BKPR-03 | Hysteresis-based backpressure with dual thresholds (high/low water) and minimum hold time | `BackpressureMonitor.ShouldSuppress()` implements the full hysteresis state machine (monitor.go:83-143). Just needs to be instantiated and wired. |
| OBSV-03 | Queue depth and WebSocket connection count exposed as Prometheus gauges | `te_queue_depth` and `te_websocket_connections` gauges already registered (metrics.go:162-171). Bug: wsResultHandler decrements QueueDepth with empty string label `""` (main.go:82) instead of the correct tenant_id. Fix requires adding tenant_id to ResultMessage and having hub inject it from hintTenants map. |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Go stdlib `os` | 1.x | Environment variable reading | `os.Getenv` for TICK_BP_ prefix vars |
| Go stdlib `strconv` | 1.x | Parsing env var string values to int/duration | Standard approach for env var parsing |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| koanf v2 | already imported | Config loading | Already handles TICK_ prefix via envCallback; TICK_BP_ vars map to `backpressure.*` keys |
| backpressure package | internal | All BP components | Already built in Phase 10, just needs instantiation |

### Alternatives Considered
None -- this is a wiring phase using only existing components and stdlib.

## Architecture Patterns

### Pattern 1: Nil-Safe Optional Dependencies
**What:** The materializer accepts optional dependencies as nil-able pointers/interfaces. When nil, the feature is disabled (backward compatible). When non-nil, the feature is active.
**When to use:** Already in use -- this is the existing pattern for `bpChecker` and `depthTracker`.
**Example:**
```go
// Current: main.go line 417 -- both nil (backpressure disabled)
materializer := scheduler.NewMaterializer(cfg, owner, querier, occWriter, jobWriter,
    txPool, dispatcher, wheelMgr, nil, nil, logger)

// Target: main.go -- both non-nil (backpressure enabled)
depthTracker := backpressure.NewQueueDepthTracker()
bpMonitor := backpressure.NewBackpressureMonitor(cfg.Backpressure, depthTracker, nil, logger)
materializer := scheduler.NewMaterializer(cfg, owner, querier, occWriter, jobWriter,
    txPool, dispatcher, wheelMgr, bpMonitor, depthTracker, logger)
```

### Pattern 2: Environment Variable Override with Kill Switch
**What:** Read TICK_BP_ prefixed env vars and overlay onto the koanf-loaded config. A separate TICK_BP_ENABLED boolean controls whether the entire subsystem is active.
**When to use:** For backpressure configuration that operators want to tune without config file changes.
**Example:**
```go
// The koanf envCallback already maps TICK_BACKPRESSURE_* to backpressure.* keys.
// However, CONTEXT.md specifies TICK_BP_* prefix which is a separate, shorter prefix.
// Two options:
// 1. Manual os.Getenv for TICK_BP_* vars (explicit, no koanf dependency)
// 2. Add "bp" as an envCallback prefix mapping to "backpressure"
// Recommendation: Manual os.Getenv is clearer and more explicit for a kill switch pattern.
```

### Pattern 3: Server-Side Tenant ID Injection
**What:** The hub injects tenant_id into ResultMessage before passing to the resultHandler, using its existing tracking maps.
**When to use:** When the executor doesn't carry metadata that only the server knows.
**Critical detail:** The `hintTenants` map is keyed by `hintID`, NOT `jobID`. Currently `handleResult` calls `delete(h.hintTenants, result.JobID)` which is a key mismatch. Need a parallel `jobTenants` map (`jobID -> tenantID`) populated during DispatchHint.
**Example:**
```go
// In DispatchHint, after tracking hint:
h.hintTenants[hint.HintID] = hint.TenantID
h.jobTenants[hint.JobID] = hint.TenantID  // NEW: for result tenant_id lookup

// In handleResult:
tenantID := h.jobTenants[result.JobID]
result.TenantID = tenantID  // Inject before passing to handler
delete(h.jobTenants, result.JobID)
```

### Anti-Patterns to Avoid
- **Modifying executor protocol for tenant_id**: The CONTEXT.md explicitly says "no executor-side changes needed". The hub must inject tenant_id server-side.
- **Storing tenant_id only in hintTenants**: The map is keyed by hintID, but results arrive with jobID. A separate lookup map is needed.
- **Creating BP components after materializer**: The tracker and monitor must be instantiated BEFORE NewMaterializer is called (dependency order).
- **Blocking dispatch on all-executors-full**: Per CONTEXT.md, when all executors are full, skip dispatch entirely and let next tick retry. Do NOT block or queue internally.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Queue depth tracking | Custom atomic counter | `backpressure.QueueDepthTracker` | Already built with sync.Map + atomic.Int64, floor-at-zero, gauge sync |
| Hysteresis state machine | Custom state tracking | `backpressure.BackpressureMonitor` | Already built with per-tenant state, global ceiling, hold time |
| Config validation | Custom validation | `backpressure.BackpressureConfig.Validate()` | Already validates all invariants |
| Env var mapping | Custom parser | koanf env provider + manual TICK_BP_ fallback | Existing pattern in config.go |

**Key insight:** Every component is already built. The work is purely wiring and fixing a label mismatch.

## Common Pitfalls

### Pitfall 1: hintTenants Map Key Mismatch
**What goes wrong:** The `hintTenants` map in hub.go is keyed by `hintID` (populated in `DispatchHint` line 453), but `handleResult` deletes by `result.JobID` (line 396). These are different IDs. Looking up tenant_id by jobID in hintTenants will always return empty string.
**Why it happens:** The map was added in Phase 9.1 for hint ack metrics (which use hintID correctly). The result handler was not updated to use the correct key or a separate map.
**How to avoid:** Add a parallel `jobTenants` map (`jobID -> tenantID`) populated during `DispatchHint` using `hint.JobID` as key. Use this map in `handleResult` for tenant_id lookup and cleanup.
**Warning signs:** QueueDepth gauge labels showing empty string instead of tenant IDs in Prometheus.

### Pitfall 2: TICK_BP_ vs TICK_BACKPRESSURE_ Env Var Naming
**What goes wrong:** The existing koanf envCallback maps `TICK_BACKPRESSURE_*` to `backpressure.*` keys. The CONTEXT.md decision specifies `TICK_BP_*` as the prefix. These are different prefixes.
**Why it happens:** The TICK_BP_ prefix is shorter and more operator-friendly, but koanf's env provider uses TICK_ prefix with section name mapping.
**How to avoid:** Use manual `os.Getenv("TICK_BP_*")` for the short-form env vars to override the koanf-loaded values. This gives operators both options: `TICK_BACKPRESSURE_PER_TENANT_HIGH_WATER` (via koanf) or `TICK_BP_HIGH_WATER` (via manual override). The manual override takes precedence.
**Warning signs:** Operators set TICK_BP_HIGH_WATER but the value doesn't take effect.

### Pitfall 3: Wiring Order in main.go
**What goes wrong:** If `QueueDepthTracker` or `BackpressureMonitor` are created after the materializer, they won't be passed to it (passed as nil).
**Why it happens:** main.go has a linear construction order with numbered sections.
**How to avoid:** Create BP components between the metrics registry initialization (section 1.5) and the materializer creation (section 7.5). Section 6.3 or similar is appropriate -- after config is loaded and validated, before any component that uses BP.
**Warning signs:** Backpressure code path never triggers despite high queue depth.

### Pitfall 4: wsResultHandler Needs depthTracker Reference
**What goes wrong:** The wsResultHandler is constructed in main.go before the depthTracker exists. If the handler uses `depthTracker.Dec()` but doesn't have a reference, it falls back to raw gauge decrement.
**Why it happens:** The handler struct is created at section 6.7 but depthTracker should be created earlier.
**How to avoid:** Create depthTracker early (section 6.3), then pass it to the wsResultHandler struct. The handler should check `if depthTracker != nil { depthTracker.Dec(tenantID) } else { observability.QueueDepth.WithLabelValues(tenantID).Dec() }`.
**Warning signs:** Queue depth counter drifts because Inc uses tracker but Dec uses raw gauge.

### Pitfall 5: Kill Switch Race Condition
**What goes wrong:** If TICK_BP_ENABLED=false is checked after components are already created, the components exist but aren't wired.
**Why it happens:** Boolean checked at wrong point in construction sequence.
**How to avoid:** Check TICK_BP_ENABLED BEFORE creating QueueDepthTracker and BackpressureMonitor. If disabled, leave both as nil -- the materializer and wsResultHandler already handle nil correctly.
**Warning signs:** Memory allocated for unused BP components.

### Pitfall 6: Grace Period Eviction of Tenant Tracking
**What goes wrong:** When an executor disconnects and its grace period expires, `handleGraceExpiry` deletes `h.inflight[executorID]` (line 285) but does NOT clean up `hintTenants` entries for those abandoned hints. This means the tenant lookup map grows unboundedly.
**Why it happens:** The grace period cleanup was designed before tenant_id tracking was added.
**How to avoid:** In `handleGraceExpiry`, iterate the abandoned hints and delete their entries from both `hintTenants` and the new `jobTenants` map.
**Warning signs:** Memory growth in hub over time, especially with frequent executor disconnects.

## Code Examples

Verified patterns from the existing codebase:

### Current Materializer Instantiation (to be modified)
```go
// cmd/tick-engine/main.go, line 412-417
materializer := scheduler.NewMaterializer(scheduler.MaterializerConfig{
    TickSize:         cfg.Scheduler.TickSize,
    BatchSize:        cfg.Scheduler.BatchSize,
    DefaultGraceMs:   cfg.Scheduler.MisfireGraceMs,
    MaxCatchupWindow: 24 * time.Hour,
}, manager, occRepo, occRepo, jobRepo, pools.General, &dispatcherAdapter{d: dispatcher}, wheelMgr, nil, nil, logger)
// The last two nil arguments are bpChecker and depthTracker
```

### Current wsResultHandler QueueDepth Bug
```go
// cmd/tick-engine/main.go, line 82
observability.QueueDepth.WithLabelValues("").Dec()  // BUG: empty string instead of tenant_id
```

### In-Process Dispatcher Correct Pattern (to mirror)
```go
// internal/dispatch/dispatcher.go, line 515
observability.QueueDepth.WithLabelValues(job.TenantID.String()).Dec()
// This is the correct pattern -- uses actual tenant_id
```

### Materializer Backpressure Check (already coded, needs non-nil wiring)
```go
// internal/scheduler/materializer.go, lines 227-234
if m.bpChecker != nil {
    suppressed, depth := m.bpChecker.ShouldSuppress(def.TenantID.String())
    if suppressed {
        logger.Info("materialization suppressed by backpressure", "queue_depth", depth)
        observability.BackpressureSuppressions.WithLabelValues(def.TenantID.String()).Inc()
        return nil
    }
}
```

### Materializer Depth Tracker Increment (already coded, needs non-nil wiring)
```go
// internal/scheduler/materializer.go, lines 297-301
if m.depthTracker != nil {
    m.depthTracker.Inc(def.TenantID.String())
} else {
    observability.QueueDepth.WithLabelValues(def.TenantID.String()).Inc()
}
```

### Hub routeHint Capacity Check (already exists)
```go
// internal/wsconn/hub.go, lines 484-485
if conn.inflight >= conn.maxConc {
    continue
}
```

### BackpressureConfig with koanf Tags (already in config.go)
```go
// internal/config/config.go, line 34
Backpressure backpressure.BackpressureConfig `koanf:"backpressure"`
// koanf envCallback maps TICK_BACKPRESSURE_* to backpressure.* keys
// e.g., TICK_BACKPRESSURE_PER_TENANT_HIGH_WATER -> backpressure.per_tenant_high_water
```

### Env Var Override Pattern (manual, for TICK_BP_ prefix)
```go
// Recommended pattern for TICK_BP_ short-form env vars:
func applyBPEnvOverrides(cfg *backpressure.BackpressureConfig) {
    if v := os.Getenv("TICK_BP_HIGH_WATER"); v != "" {
        if n, err := strconv.Atoi(v); err == nil {
            cfg.PerTenantHighWater = n
        } else {
            slog.Warn("invalid TICK_BP_HIGH_WATER, using default", "value", v, "error", err)
        }
    }
    // Repeat for LOW_WATER, GLOBAL_CEILING, HOLD_TIME
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| QueueDepth direct gauge only | QueueDepthTracker with atomic counters + gauge sync | Phase 10 | Enables backpressure decisions; nil-safe backward compat |
| No backpressure checking | BackpressureMonitor with hysteresis | Phase 10 | All components built but not wired in main.go |
| Empty string tenant_id in WS results | (To be fixed) Hub-injected tenant_id | Phase 13 | Fixes OBSV-03 label mismatch |

**Deprecated/outdated:**
- Direct `observability.QueueDepth.WithLabelValues().Inc/Dec()` in materializer -- replaced by `depthTracker.Inc/Dec()` when tracker is non-nil (Phase 10 pattern). The wsResultHandler still uses the old direct pattern and needs updating.

## Open Questions

1. **hintTenants cleanup on grace period expiry**
   - What we know: `handleGraceExpiry` cleans up `h.inflight[executorID]` but not `hintTenants` entries for those hints.
   - What's unclear: Is this an existing memory leak or is it bounded by hint ack timeout cleanup?
   - Recommendation: Fix as part of Phase 13 by iterating `gs.inflight` keys and deleting from `hintTenants`/`jobTenants`. Low risk, clear improvement.

2. **koanf TICK_BACKPRESSURE_ vs manual TICK_BP_ priority**
   - What we know: koanf already maps `TICK_BACKPRESSURE_PER_TENANT_HIGH_WATER` to `backpressure.per_tenant_high_water`. CONTEXT.md wants `TICK_BP_HIGH_WATER`.
   - What's unclear: Should both work? Should TICK_BP_ override TICK_BACKPRESSURE_?
   - Recommendation: Apply manual TICK_BP_ overrides AFTER koanf load in `applyDefaults` or a new post-load step. This means both prefixes work, with TICK_BP_ taking precedence. Document both in config.toml comments.

3. **Hub routeHint already skips at-capacity executors**
   - What we know: `routeHint` (hub.go:484) already checks `conn.inflight >= conn.maxConc` and skips. The CONTEXT.md says "skip executors with zero available slots (InFlight >= MaxSlots when MaxSlots > 0)".
   - What's unclear: Is the existing check sufficient, or do we need an additional explicit check?
   - Recommendation: The existing check IS the same logic -- `conn.maxConc` is updated from `ack.MaxSlots` (hub.go:378). The check already skips when `inflight >= maxConc`. BKPR-02 may already be satisfied. Verify by tracing the code path. If MaxSlots=0 (old executor), `maxConc` comes from RegisterMessage.MaxConcurrent. The behavior is already correct. The additional explicit guard `if ack.MaxSlots > 0` is just for clarity, not functional change.

## Sources

### Primary (HIGH confidence)
- `cmd/tick-engine/main.go` - Current production wiring, materializer instantiation with nil BP args (lines 412-417)
- `internal/backpressure/tracker.go` - QueueDepthTracker implementation (Inc/Dec/Get/Global/Reset)
- `internal/backpressure/monitor.go` - BackpressureMonitor with hysteresis state machine
- `internal/backpressure/config.go` - BackpressureConfig with Validate() and DefaultConfig()
- `internal/scheduler/materializer.go` - ShouldSuppress path (lines 227-234), depthTracker.Inc path (lines 297-301)
- `internal/wsconn/hub.go` - hintTenants map, routeHint capacity check, handleResult, handleHintAck
- `internal/wsconn/messages.go` - ResultMessage struct (no tenant_id field currently)
- `internal/config/config.go` - BackpressureConfig in Config struct, envCallback prefix mapping, applyDefaults
- `internal/dispatch/dispatcher.go` - Correct QueueDepth.Dec with tenant_id (lines 515, 683)
- `internal/observability/metrics.go` - QueueDepth, WebSocketConnections gauge definitions

### Secondary (MEDIUM confidence)
- `.planning/phases/13-backpressure-metrics-wiring/13-CONTEXT.md` - User decisions constraining implementation
- `.planning/REQUIREMENTS.md` - BKPR-01, BKPR-02, BKPR-03, OBSV-03 definitions
- `.planning/STATE.md` - Phase 10 decisions about nil-safe fields, hysteresis, env callback

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - No external libraries needed; all components already exist in the codebase
- Architecture: HIGH - Direct code examination; all wiring points identified with line numbers
- Pitfalls: HIGH - Found the hintTenants key mismatch bug and env var prefix collision through code inspection

**Research date:** 2026-02-27
**Valid until:** 2026-03-27 (stable -- internal codebase wiring, no external dependencies)
