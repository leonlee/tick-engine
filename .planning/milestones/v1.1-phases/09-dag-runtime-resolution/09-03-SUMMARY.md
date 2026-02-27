---
phase: 09-dag-runtime-resolution
plan: 03
subsystem: dag, dispatch, control, observability, runtime
tags: [dag, timeout-sweep, force-resolve, dep-metrics, integration-wiring, completion-hook]

# Dependency graph
requires:
  - phase: 09-dag-runtime-resolution
    provides: pending_deps/dep_failed states, job_dependencies table, JobDependencyRepository, DAGConfig
  - phase: 09-dag-runtime-resolution
    provides: DependencyResolver with gate evaluation, failure cascading, CompletionHook
  - phase: 08-websocket-dispatch
    provides: wsResultHandler, ExecutorHub, CommandService
  - phase: 05-dispatcher
    provides: Dispatcher with handleSuccess/handleDeadLetter
provides:
  - DepTimeoutSweep background goroutine with periodic scan and dep_failed transition
  - ForceResolve method on DependencyResolver for admin escape hatch
  - force_resolve action in control plane with ForceResolver interface
  - 4 DAG Prometheus metrics: PendingDepsGauge, DepResolutionLatency, DepTimeoutTotal, DepResolvedTotal
  - JobStateUpdater repository adapter for transactional state mutations
  - Full main.go integration: resolver, sweep, hooks, config all connected
affects: [phase-10-backpressure, phase-11-history-api, operational-monitoring]

# Tech tracking
tech-stack:
  added: []
  patterns: [timeout sweep goroutine, force-resolve control escape hatch, JobStateUpdater adapter, metric-instrumented resolver]

key-files:
  created:
    - internal/dag/sweep.go
    - internal/dag/sweep_test.go
    - internal/repository/job_state_updater.go
  modified:
    - internal/dag/resolver.go
    - internal/control/service.go
    - internal/observability/metrics.go
    - cmd/tick-engine/main.go

key-decisions:
  - "JobStateUpdater extracted to repository package (not main.go adapter) for clean separation and reusability"
  - "force_resolve uses colon-separated jobID:scheduleID in target_id for consistent control plane format"
  - "DAG sweep cancellation placed after dispatcher stop in shutdown order for final cascade processing"
  - "DepResolutionLatency recorded at resolver level (not sweep) for accurate per-resolution timing"

patterns-established:
  - "SweepStore interface for periodic background scan operations (follows RecoveryScanner pattern)"
  - "force_resolve bypasses WebSocket dispatch, goes direct to DB (not all control commands need executor)"
  - "SetForceResolver setter on CommandService (same pattern as SetCompletionHook on Dispatcher)"
  - "Metric instrumentation at resolution point: latency histogram + outcome counter + gauge decrement"

requirements-completed: [DAG-01, DAG-04]

# Metrics
duration: 7min
completed: 2026-02-26
---

# Phase 9 Plan 03: DepTimeoutSweep, Force-Resolve, DAG Metrics, and Integration Summary

**Timeout sweep detects expired pending_deps jobs, force-resolve admin escape hatch via control plane, 4 DAG Prometheus metrics, and full main.go wiring of resolver/sweep/hooks**

## Performance

- **Duration:** 7 min
- **Started:** 2026-02-26T01:13:03Z
- **Completed:** 2026-02-26T01:20:30Z
- **Tasks:** 2
- **Files modified:** 7

## Accomplishments
- DepTimeoutSweep goroutine runs at configurable interval (default 10s), transitions expired pending_deps to dep_failed with timeout metadata, cascades via CompletionHook
- force_resolve control command allows admin to unblock pending_deps jobs to queued with priority boost, bypassing gate evaluation
- 4 new DAG metrics registered: PendingDepsGauge (gauge), DepResolutionLatency (histogram), DepTimeoutTotal (counter), DepResolvedTotal (counter with action label)
- Full main.go integration: DependencyResolver wired to Dispatcher and wsResultHandler, sweep goroutine started, ForceResolver on CommandService
- JobStateUpdater in repository provides SELECT ... FOR UPDATE based TransitionJobInTx, SetDepMetadataInTx, and BoostPriorityInTx

## Task Commits

Each task was committed atomically:

1. **Task 1: DepTimeoutSweep, force-resolve control extension, and DAG metrics** - `e6e52f3` (feat)
2. **Task 2: main.go full wiring and config.toml update** - `c79be4e` (feat)

## Files Created/Modified
- `internal/dag/sweep.go` - DepTimeoutSweep with Run, sweep, timeoutJob methods following RecoveryScanner pattern
- `internal/dag/sweep_test.go` - 6 tests: transition, race detection, cascade hook, empty, default interval, context cancellation
- `internal/repository/job_state_updater.go` - JobStateUpdater with TransitionJobInTx (FOR UPDATE), SetDepMetadataInTx, BoostPriorityInTx
- `internal/dag/resolver.go` - Added ForceResolve method, metrics instrumentation (latency, counters, gauge), time import
- `internal/control/service.go` - ForceResolver interface, force_resolve in validActions, job in validTargetTypes, handleForceResolve method
- `internal/observability/metrics.go` - PendingDepsGauge, DepResolutionLatency, DepTimeoutTotal, DepResolvedTotal definitions and registration
- `cmd/tick-engine/main.go` - Full DAG wiring: depRepo, jobStateUpdater, depResolver, completionHook on dispatcher/wsResultHandler, depSweep, forceResolver on commandService

## Decisions Made
- JobStateUpdater extracted as its own type in repository package rather than inlining in main.go -- cleaner separation, reusable across tests, follows existing repository conventions.
- force_resolve target_id uses "jobID:scheduleID" colon format with SplitN parsing -- simple, consistent with composite key pattern.
- DAG sweep shutdown placed after dispatcher stop but before recovery scanner -- ensures final dep_failed cascades from in-flight jobs are processed.
- DepResolutionLatency measured around the full resolution transaction in resolver (not in sweep), giving accurate per-dependency-resolution timing.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] .gitignore matches cmd/tick-engine source directory**
- **Found during:** Task 2 (main.go commit)
- **Issue:** The .gitignore pattern for the `tick-engine` binary also matched the `cmd/tick-engine/` source directory
- **Fix:** Used `git add -f cmd/tick-engine/main.go` to force-add (same approach as Plan 02)
- **Files modified:** None (git operation only)
- **Committed in:** c79be4e

---

**Total deviations:** 1 auto-fixed (1 blocking)
**Impact on plan:** Known issue from Plan 02, same workaround applied. No scope creep.

## Issues Encountered
None beyond the .gitignore issue documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Phase 9 (DAG Runtime Resolution) is fully complete:
  - Plan 01: Domain foundation (states, table, repository, config)
  - Plan 02: DependencyResolver (gate evaluation, cascading, hooks)
  - Plan 03: Timeout sweep, force-resolve, metrics, main.go integration
- All components wired and tested end-to-end
- Ready for Phase 10 (Backpressure) which can observe DAG metrics for capacity planning

## Self-Check: PASSED

All 7 files verified present. All 2 commits verified in git log.

---
*Phase: 09-dag-runtime-resolution*
*Completed: 2026-02-26*
