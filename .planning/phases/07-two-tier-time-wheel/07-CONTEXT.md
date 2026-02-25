# Phase 7: Two-Tier Time Wheel - Context

**Gathered:** 2026-02-25
**Status:** Ready for planning

<domain>
## Phase Boundary

Per-partition memory wheel with 1-second tick and 60-slot circular buffer dispatches due jobs without DB queries on the hot path. DB minute-buckets remain the authoritative source of truth and are promoted into the wheel via a configurable lookahead window. On partition rebalance, the new owner rebuilds its wheel from DB and reconciles in-flight jobs using misfire policies. Paused/cancelled schedules caught via mandatory DB re-check before dispatch.

</domain>

<decisions>
## Implementation Decisions

### Misfire policies
- Fire-if-within-window: jobs overdue within a configurable misfire window are fired late; jobs beyond the window are skipped
- Misfire window is per-schedule with a global default (each schedule can override its own tolerance)
- Misfired-beyond-window jobs get a dead-letter entry (queryable) plus increment a Prometheus misfire counter
- During rebalance, new owner waits a grace period before re-dispatching in-flight jobs from the old owner (wait-then-redispatch pattern to reduce double-fire)

### Dispatch ordering
- FIFO by creation time when multiple jobs fire at the same tick
- Wheel dispatches all jobs in the current tick before advancing to the next tick (no spill-to-next-tick; tick drift visible via metrics)
- Each partition runs its own independent tick goroutine (no cross-partition synchronization on a node)
- Wheel pushes jobs into an in-memory dispatch queue; a separate dispatcher drains the queue to executors (decouples tick timing from executor availability)

### Configuration surface
- Tick interval (1 second) and slot count (60) are hardcoded — not configurable
- Promotion lookahead window is node-level config (environment variable or config file), default 2 minutes
- Dispatch queue max depth is configurable with a sensible default
- Rebalance grace period is a separate config from the per-schedule misfire window (distinct timeout semantics)

### Promotion freshness
- Event-driven promotion: materializer notifies promoter when new minute-buckets are created, with periodic poll as fallback
- Mandatory DB re-check at dispatch time (per-job, not batched) to catch paused/cancelled schedules
- Promoted jobs from paused/cancelled schedules are marked as "skipped" in DB (queryable status, not silently dropped)
- Skipped is final: resuming a paused schedule does not re-evaluate previously skipped jobs; next occurrence materializes normally

### Claude's Discretion
- Exact dispatch queue implementation (Go channel, ring buffer, etc.)
- Promotion poll interval for the fallback mechanism
- DB query optimization for per-job re-check at dispatch time
- Wheel data structure internals and slot management
- Grace period default value for rebalance wait-then-redispatch

</decisions>

<specifics>
## Specific Ideas

- Dispatch queue decouples the wheel from executor availability — this is the integration point for Phase 8 WebSocket dispatch
- Dead-letter entries for misfired jobs align with Phase 12 data retention (dead-letter has its own TTL)
- Tick drift metric (when dispatch-all-before-advancing causes the wheel to lag wall clock) serves as an early warning for Phase 10 backpressure

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 07-two-tier-time-wheel*
*Context gathered: 2026-02-25*
