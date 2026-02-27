---
phase: 09-dag-runtime-resolution
plan: 02
subsystem: dag, dispatch, runtime
tags: [dag, dependency-resolver, gate-evaluation, completion-hook, cascade, priority-boost]

# Dependency graph
requires:
  - phase: 09-dag-runtime-resolution
    provides: pending_deps/dep_failed states, job_dependencies table, JobDependencyRepository, DAGConfig
  - phase: 05-dispatcher
    provides: Dispatcher with handleSuccess/handleDeadLetter terminal paths
  - phase: 08-websocket-dispatch
    provides: wsResultHandler for WebSocket result persistence
provides:
  - DependencyResolver service implementing CompletionHook with all/any/threshold gate evaluation
  - Failure cascading with configurable max depth limit
  - Priority boost for jobs transitioning pending_deps to queued
  - dep_metadata JSON on dep_failed transitions with upstream failure details
  - CompletionHook field wired into Dispatcher (handleSuccess, handleDeadLetter)
  - CompletionHook field wired into wsResultHandler (WebSocket results)
affects: [09-03-PLAN, dag-timeout-sweep, control-plane-force-resolve, main-integration]

# Tech tracking
tech-stack:
  added: []
  patterns: [CompletionHook callback interface, gate evaluation pure function, recursive cascade with depth limit, nil-safe hook invocation]

key-files:
  created:
    - internal/dag/resolver.go
    - internal/dag/resolver_test.go
  modified:
    - internal/dispatch/dispatcher.go
    - cmd/tick-engine/main.go

key-decisions:
  - "Priority boost hardcoded at 10 (modest boost per RESEARCH.md Pitfall 6)"
  - "Cascade depth tracked via internal onJobCompletedAtDepth to correctly propagate depth through recursive OnJobCompleted calls"
  - "CompletionHook set via SetCompletionHook setter (not constructor param) for backward compatibility"
  - "wsResultHandler passes empty tenantID to resolver; resolver queries when needed"

patterns-established:
  - "CompletionHook callback interface for post-terminal-state actions"
  - "evaluateGates as pure function for testability: takes edges, returns (resolved, failed)"
  - "Function-field mock pattern (mockDepStore, mockJobUpdater) following existing dispatch test conventions"
  - "Nil-safe hook invocation pattern: check != nil before calling"

requirements-completed: [DAG-01, DAG-02, DAG-03]

# Metrics
duration: 6min
completed: 2026-02-26
---

# Phase 9 Plan 02: DependencyResolver Summary

**DependencyResolver with all/any/threshold gate evaluation, recursive failure cascading, priority boost, and CompletionHook wired into Dispatcher and wsResultHandler**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-26T01:04:15Z
- **Completed:** 2026-02-26T01:10:00Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments
- DependencyResolver implements CompletionHook with correct gate evaluation for all three modes (all/any/threshold)
- Failure cascading propagates dep_failed recursively with configurable max depth, preventing infinite loops
- CompletionHook wired into both in-process dispatcher (handleSuccess, handleDeadLetter) and wsResultHandler
- 21 test cases covering all gate modes, cascade behavior, depth limits, metadata, and edge cases

## Task Commits

Each task was committed atomically:

1. **Task 1: DependencyResolver with gate evaluation, failure cascading, and priority boost** - `7bde666` (feat)
2. **Task 2: Wire CompletionHook into Dispatcher and wsResultHandler** - `3744fb4` (feat)

## Files Created/Modified
- `internal/dag/resolver.go` - DependencyResolver service with CompletionHook, gate evaluation, cascade, priority boost, dep_metadata
- `internal/dag/resolver_test.go` - 21 test cases with mock implementations for all interfaces
- `internal/dispatch/dispatcher.go` - CompletionHook interface, completionHook field, SetCompletionHook, hook calls in handleSuccess and handleDeadLetter
- `cmd/tick-engine/main.go` - completionHook field on wsResultHandler, hook call after WS result persistence

## Decisions Made
- Priority boost hardcoded at 10 (lower = higher priority). Modest value per RESEARCH.md Pitfall 6 to avoid starvation of non-DAG jobs.
- Cascade depth tracked via internal `onJobCompletedAtDepth` method rather than a depth field on the struct, keeping the public API clean while correctly propagating depth through recursive calls.
- CompletionHook configured via `SetCompletionHook` setter method (not constructor parameter) for backward compatibility -- existing code that creates Dispatchers without DAG support continues to work unchanged.
- wsResultHandler passes empty string for tenantID to the resolver; the resolver can query tenant_id from the job row when needed for metrics labeling.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed cascade depth propagation**
- **Found during:** Task 1 (DependencyResolver implementation)
- **Issue:** `OnJobCompleted` always passed depth=0 to `resolveDownstream`, so cascade depth was never incremented during recursive calls
- **Fix:** Introduced `onJobCompletedAtDepth` internal method that accepts and propagates depth. Public `OnJobCompleted` calls it with depth=0; cascade calls it with depth+1.
- **Files modified:** internal/dag/resolver.go
- **Verification:** TestOnJobCompleted_CascadeDepthLimit passes (stops at maxCascadeDepth=2)
- **Committed in:** 7bde666 (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 bug fix)
**Impact on plan:** Bug fix was essential for correct cascade depth limiting. No scope creep.

## Issues Encountered
- `cmd/tick-engine/main.go` matched the `.gitignore` pattern for the `tick-engine` binary; used `git add -f` to force-add the source file.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- DependencyResolver and CompletionHook are implemented and tested
- Plan 03 (DepTimeoutSweep + integration wiring) can now:
  - Create the timeout sweep using FindPendingDepsJobsPastDeadline from Plan 01
  - Wire DependencyResolver instance to Dispatcher and wsResultHandler in main.go
  - Add force-resolve control plane endpoint

## Self-Check: PASSED

All 4 files verified present. All 2 commits verified in git log.

---
*Phase: 09-dag-runtime-resolution*
*Completed: 2026-02-26*
