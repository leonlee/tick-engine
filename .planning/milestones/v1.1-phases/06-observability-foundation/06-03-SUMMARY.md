---
phase: 06-observability-foundation
plan: 03
subsystem: observability
tags: [slog, structured-logging, correlation, recovery-scanner]

# Dependency graph
requires:
  - phase: 06-observability-foundation (plan 02)
    provides: WithCorrelation and LogFromContext context-based logging pattern
provides:
  - partition_id correlation field in recovery scanner per-job log lines
  - Full OBSV-02 satisfaction (all hot-path log lines include structured correlation fields)
affects: [recovery, dispatch, observability]

# Tech tracking
tech-stack:
  added: []
  patterns: [per-job correlation context enrichment in recovery scanner loops]

key-files:
  created: []
  modified: [internal/dispatch/recovery.go]

key-decisions:
  - "partition_id added at per-job level (not scan level) since scanner handles multiple partitions simultaneously and partition_id is scalar per job"

patterns-established:
  - "Per-job correlation: every per-job processing loop should enrich context with all available correlation fields including partition_id"

requirements-completed: [OBSV-01, OBSV-02, OBSV-03, OBSV-04]

# Metrics
duration: 1min
completed: 2026-02-25
---

# Phase 6 Plan 3: Recovery Scanner partition_id Correlation Summary

**Added slog.Int("partition_id", job.PartitionID) to both per-job correlation contexts in recovery scanner, closing the single OBSV-02 verification gap**

## Performance

- **Duration:** 1 min
- **Started:** 2026-02-25T05:19:13Z
- **Completed:** 2026-02-25T05:19:58Z
- **Tasks:** 1
- **Files modified:** 1

## Accomplishments
- Added partition_id to per-job WithCorrelation call in failStaleRunningJobs
- Added full per-job correlation context (tenant_id, schedule_id, job_id, partition_id) to reDispatchQueuedJobs loop
- Passed enriched jobCtx to Dispatch call instead of bare ctx in reDispatchQueuedJobs
- Closed verification gap: truth #10 from 06-VERIFICATION.md now satisfied

## Task Commits

Each task was committed atomically:

1. **Task 1: Add partition_id to recovery scanner per-job correlation context** - `969a984` (feat)

**Plan metadata:** (pending final commit)

## Files Created/Modified
- `internal/dispatch/recovery.go` - Added slog.Int("partition_id", job.PartitionID) to both per-job correlation contexts in failStaleRunningJobs and reDispatchQueuedJobs

## Decisions Made
- partition_id added at per-job level (not scan level) since the recovery scanner handles multiple partitions simultaneously and partition_id is only meaningful as a scalar at the individual job level

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Phase 6 (Observability Foundation) is now fully complete with all 4 OBSV requirements satisfied
- All 15/15 verification truths now pass (gap in truth #10 is closed)
- Ready to proceed to Phase 7 (Two-Tier Time Wheel)

## Self-Check: PASSED

- FOUND: 06-03-SUMMARY.md
- FOUND: commit 969a984
- FOUND: internal/dispatch/recovery.go

---
*Phase: 06-observability-foundation*
*Completed: 2026-02-25*
