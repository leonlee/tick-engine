# Phase 10: Backpressure - Context

**Gathered:** 2026-02-26
**Status:** Ready for planning

<domain>
## Phase Boundary

The system throttles job creation and dispatch under load, preventing queue explosion while maintaining tenant isolation. Covers materializer queue-depth throttling, executor capacity tracking, and hysteresis-based backpressure. Does not cover alerting infrastructure, auto-scaling, or capacity planning tooling.

</domain>

<decisions>
## Implementation Decisions

### Throttle response
- Materializer skips materialization when a tenant exceeds its queue depth threshold — does not create the job row
- Suppressed occurrences are naturally retried on the next tick when the wheel re-checks
- If an occurrence's due window passes while suppressed, it follows the schedule's existing misfire policy (skip, fire-once, etc.)
- On the dispatch side, jobs targeting a full executor stay queued; scheduler tries other available executors first, jobs wait if all executors are full
- Both per-tenant and global system-wide ceilings: per-tenant thresholds prevent noisy neighbors, global ceiling protects the system if many tenants spike simultaneously

### Threshold defaults
- Per-tenant: 1000 high-water (activate backpressure), 500 low-water (deactivate)
- Global system-wide ceiling: 10,000 total queued jobs across all tenants
- Minimum hold time: 10 seconds — backpressure stays active for at least 10 seconds after activation even if queue drops below low-water
- Tenants can override default thresholds with custom high/low water marks (per-tenant configuration)

### Capacity model
- Executor capacity defined as concurrent job slots (max number of simultaneous jobs)
- Default max slots per executor: 50
- Executors report capacity (current in-flight count and max slots) in heartbeat acks — no new message type needed
- If scheduler hasn't received a recent heartbeat from an executor, treat it as full (no dispatch) — conservative approach, existing reconnect logic handles recovery

### Operator visibility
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

</decisions>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches. The system should follow existing patterns from Phase 6 (observability), Phase 7 (wheel/materializer), and Phase 8 (WebSocket/executor).

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 10-backpressure*
*Context gathered: 2026-02-26*
