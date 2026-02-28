---
phase: 15-concurrency-shutdown-safety
plan: 02
subsystem: infra
tags: [goroutine, shutdown, concurrency, done-channel, context-cancellation]

# Dependency graph
requires:
  - phase: 09-dag-runtime-resolution
    provides: DepTimeoutSweep with Run(ctx) pattern
  - phase: 11-retention-purge
    provides: Reaper with Run(ctx) pattern
provides:
  - DepTimeoutSweep.Shutdown() with done-channel join and configurable hard timeout
  - Reaper.Shutdown() with done-channel join and configurable hard timeout
  - ShutdownTimeoutError type in both dag and retention packages
  - main.go ordered shutdown using Shutdown() instead of bare context cancel
affects: [shutdown-ordering, graceful-shutdown]

# Tech tracking
tech-stack:
  added: []
  patterns: [done-channel goroutine join with configurable timeout, ShutdownTimeoutError for timeout detection]

key-files:
  created: []
  modified:
    - internal/dag/sweep.go
    - internal/dag/sweep_test.go
    - internal/retention/reaper.go
    - internal/retention/reaper_test.go
    - cmd/tick-engine/main.go

key-decisions:
  - "ShutdownTimeoutError defined in each package (dag, retention) rather than shared -- keeps packages independent with no shared error package"
  - "Shutdown uses sync.Once for cancel to make it idempotent and safe for multiple callers"
  - "Run() stores ctx/cancel internally so Shutdown() can cancel without requiring callers to hold a cancel func"

patterns-established:
  - "Goroutine shutdown join: Run(ctx) stores ctx/cancel, defers close(done), Shutdown() cancels + waits on done with timeout"
  - "ShutdownTimeoutError type for detecting stuck goroutines during graceful shutdown"

requirements-completed: [CONC-02]

# Metrics
duration: 5min
completed: 2026-02-28
---

# Phase 15 Plan 02: Goroutine Shutdown Join Summary

**Done-channel join with configurable hard timeout for DAG sweep and retention reaper goroutines, replacing bare context cancellation in main.go shutdown sequence**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-28T03:47:24Z
- **Completed:** 2026-02-28T03:52:54Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- DepTimeoutSweep and Reaper now have Shutdown() methods that cancel context and wait for goroutine exit via done channel
- Both return ShutdownTimeoutError if goroutine doesn't terminate within configurable timeout (default 30s)
- main.go shutdown sequence uses Shutdown() with error logging instead of bare cancelSweep()/cancelReaper()
- Tests prove goroutines are joined (not just cancelled) and timeout error works correctly
- Shutdown is idempotent (safe to call multiple times via sync.Once)

## Task Commits

Each task was committed atomically:

1. **Task 1: Add Shutdown methods to DepTimeoutSweep and Reaper** - `d2c7747` (feat)
2. **Task 2: Wire Shutdown methods in main.go and add shutdown join tests** - `0ac5d7b` (feat)

## Files Created/Modified
- `internal/dag/sweep.go` - Added ShutdownTimeoutError, ctx/cancel/done/once fields, Shutdown() method, updated Run() to close done channel
- `internal/dag/sweep_test.go` - Added ShutdownJoins, ShutdownTimeout, ShutdownIdempotent tests; updated constructor calls for new signature
- `internal/retention/reaper.go` - Added ShutdownTimeoutError, ctx/cancel/done/once fields, Shutdown() method, ShutdownTimeout config, updated Run()
- `internal/retention/reaper_test.go` - Added ShutdownJoins, ShutdownTimeout, ShutdownIdempotent tests
- `cmd/tick-engine/main.go` - Replaced cancelSweep()/cancelReaper() with Shutdown() calls, added shutdownTimeout params

## Decisions Made
- ShutdownTimeoutError defined in each package rather than shared -- keeps dag and retention independent, avoids creating a shared error package for 2 simple types
- Shutdown uses sync.Once for the cancel call to make it idempotent and safe for concurrent callers
- Run() stores its own context/cancel internally (from parent ctx) so Shutdown() can cancel without requiring main.go to hold separate cancel funcs

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- DAG sweep and reaper goroutines now properly join on shutdown, resolving the "DAG sweep/reaper goroutines lack wg.Wait() join on shutdown" blocker noted in STATE.md
- Phase 15 concurrency/shutdown safety work continues with any remaining plans
- Phase 16 (QueueDepthTracker.Dec() bypass) is unblocked

## Self-Check: PASSED

All 5 files verified present. Both task commits (d2c7747, 0ac5d7b) verified in git log.

---
*Phase: 15-concurrency-shutdown-safety*
*Completed: 2026-02-28*
