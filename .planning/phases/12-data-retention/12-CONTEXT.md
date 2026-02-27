# Phase 12: Data Retention - Context

**Gathered:** 2026-02-27
**Status:** Ready for planning

<domain>
## Phase Boundary

The system automatically purges old data to prevent unbounded storage growth. A background reaper process deletes completed jobs/runs, dead-letter entries, and audit log entries based on configurable TTLs. This phase does NOT add new query capabilities or modify existing APIs — it only adds the purge mechanism.

</domain>

<decisions>
## Implementation Decisions

### Purge Scheduling
- Fixed interval ticker on a goroutine (default: every 1 hour)
- Only the engine instance holding a dedicated "reaper" lease runs purges (reuse partition lease infrastructure)
- Wait for the first interval to elapse before running — do not purge immediately on startup
- Purge interval is configurable via engine config

### Batch Strategy
- Fixed batch size (e.g., 1000 rows per batch)
- Short sleep between batches (e.g., 100ms) to give active queries breathing room
- Cap at N batches per purge cycle to prevent a single cycle from running too long — remaining work caught next cycle
- Hard delete directly (DELETE FROM) — no soft-delete phase. Data is already past TTL.

### TTL Configuration
- TTLs live in the engine config struct alongside other settings (changed at startup via config/env)
- Three independently configurable TTL categories:
  - Jobs/runs: default 30 days
  - Dead-letter entries: default 90 days
  - Audit log entries: default 365 days
- TTL=0 means "never delete" (disables retention for that type)
- Purge interval and batch size are also configurable in the same config struct

### Observability
- Emit rows_deleted counter (labeled by entity type) and purge_duration histogram — fits Phase 6 observability foundation
- Summary log per purge cycle (one line: "purged N jobs, N dead-letter, N audit entries"), not per-batch logging
- No dry-run mode needed — data is past TTL, metrics + logs provide sufficient visibility

### History API Coordination
- TTL is the contract — history API already respects TTL boundaries and won't serve data older than the retention window
- No special coordination or locking between reaper and history API

### Claude's Discretion
- Exact default batch size and batch cap numbers
- Sleep duration between batches
- Reaper lease name and acquisition strategy
- Internal error handling and retry behavior within a purge cycle

</decisions>

<specifics>
## Specific Ideas

- Reuse the existing partition lease infrastructure for leader election — the reaper should acquire a lease just like partition owners do
- The reaper should be a clean lifecycle component: start with engine, stop with engine, respect context cancellation

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 12-data-retention*
*Context gathered: 2026-02-27*
