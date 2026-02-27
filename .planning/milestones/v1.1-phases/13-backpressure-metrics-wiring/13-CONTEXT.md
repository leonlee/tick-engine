# Phase 13: Backpressure & Metrics Wiring - Context

**Gathered:** 2026-02-27
**Status:** Ready for planning

<domain>
## Phase Boundary

Wire the fully-implemented backpressure subsystem (QueueDepthTracker, BackpressureMonitor) into the production startup path in main.go, fix the QueueDepth tenant_id label mismatch in the WS result handler, and add capacity-aware dispatch routing. Closes the last 4 v1.1 audit gaps (BKPR-01, BKPR-02, BKPR-03, OBSV-03).

</domain>

<decisions>
## Implementation Decisions

### Production Thresholds
- Keep all existing code defaults: highWater=1000, lowWater=500, globalCeiling=10000, minHoldTime=10s
- Suppression behavior: log + metric increment only (no events, no additional side effects)
- Next tick re-evaluates automatically — simple and predictable

### Configuration Exposure
- Add env var support with TICK_BP_ prefix: TICK_BP_HIGH_WATER, TICK_BP_LOW_WATER, TICK_BP_GLOBAL_CEILING, TICK_BP_HOLD_TIME
- Missing env vars silently fall back to defaults
- Log one INFO line at startup showing all active BP thresholds (whether from env or defaults)
- Add TICK_BP_ENABLED kill switch (default true). When false, pass nil to Materializer — same as current behavior, useful for debugging

### Tenant ID Resolution
- Add tenant_id field to ResultMessage struct
- Hub injects tenant_id server-side from its existing hint tracking map (hintTenants) — no executor-side changes needed
- If hub can't find tenant_id for a result (tracking map evicted): fall back to empty string + log a warning
- Result handler should call depthTracker.Dec(tenantID) when tracker is wired (symmetric with materializer's Inc() path)
- When tracker is nil, fall back to raw gauge decrement (preserving current behavior)

### Capacity-Aware Dispatch
- BackpressureMonitor decisions based on queue depth only — executor capacity influence deferred to v1.2 (BKPR-04/05)
- Per-executor metrics (te_executor_available_slots, te_executor_max_slots) are sufficient — no aggregate gauge needed
- Hub's dispatch should skip executors with zero available slots (InFlight >= MaxSlots when MaxSlots > 0) — satisfies BKPR-02 "suppresses dispatch when full"
- If ALL connected executors are full: skip dispatch entirely, let next tick retry — job stays queued, natural backpressure

### Claude's Discretion
- Exact wiring order in main.go (construction sequence)
- Error handling for invalid env var values (parse errors)
- Whether to add a helper function for env var parsing or inline it
- Test structure and coverage approach

</decisions>

<specifics>
## Specific Ideas

- Hub already has a `hintTenants` map (hint_id → tenant_id) used for HintAck metrics — reuse this same map for result tenant_id injection
- Materializer already has nil-safe checks for bpChecker and depthTracker — wiring just needs to pass non-nil instances
- The in-process dispatcher (dispatch/dispatcher.go) already decrements QueueDepth correctly with tenant_id — WS result handler should mirror that pattern

</specifics>

<deferred>
## Deferred Ideas

- Executor capacity influencing BackpressureMonitor decisions — BKPR-04/05 in v1.2
- WebSocket-level backpressure signaling to executors — BKPR-05 in v1.2
- Aggregate te_executor_total_available_slots gauge — can add if Grafana aggregation proves insufficient

</deferred>

---

*Phase: 13-backpressure-metrics-wiring*
*Context gathered: 2026-02-27*
