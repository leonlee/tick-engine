# Phase 14: Recovery & Fencing Correctness - Context

**Gathered:** 2026-02-27
**Status:** Ready for planning

<domain>
## Phase Boundary

Fix three correctness bugs in existing code: recovery retry policy propagation (RECOV-01), SQL-level materializer fencing (RECOV-02), and occurrences schema alignment with domain model (RECOV-03). No new features — strictly correctness fixes to existing paths.

</domain>

<decisions>
## Implementation Decisions

### Stale Write Behavior (Fencing)
- When a fenced write matches 0 rows (stale token), log at WARN level and skip — do not error
- Fence ALL materializer write operations (inserts and updates), not just inserts
- Include both the stale token and current token values in the warning log for debugging split-brain scenarios
- Emit a `materializer.fencing.stale_writes` counter metric so dashboards can track rebalancing churn

### Version Column Migration
- Add `version` column as NOT NULL DEFAULT 0 — existing rows automatically get version 0
- Version 0 means "pre-versioning" data; first update bumps to 1
- Enforce optimistic concurrency control: `UPDATE ... WHERE version = $expected, SET version = $expected+1`
- On OCC conflict (version mismatch), return a typed `ErrVersionConflict` error so callers can distinguish from other failures

### Missing Schedule Handling (Recovery)
- When recovery scanner can't find the schedule for a failed job, fall back to system default RetryConfig with a WARN log
- Preserves at-least-once delivery guarantee — jobs are never dropped due to deleted schedules
- Load only the RetryConfig from the schedule, not the full schedule object — minimal data fetch
- Scope strictly to RetryConfig propagation per RECOV-01 — do not expand to other schedule config (timeout, priority, etc.)
- Fallback behavior is always system default, not configurable

### Claude's Discretion
- FencedExec implementation details (how the WHERE clause is structured)
- Migration file naming and sequencing
- Test structure and fixture design
- How RetryConfig is plumbed through the recovery dispatch path

</decisions>

<specifics>
## Specific Ideas

- Fencing philosophy: stale writes are expected during partition rebalancing, not errors — the new owner handles the work
- OCC on version column is consistent with the fencing-first philosophy of this phase
- Recovery fallback to default preserves the core system guarantee (at-least-once delivery)

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 14-recovery-fencing-correctness*
*Context gathered: 2026-02-27*
