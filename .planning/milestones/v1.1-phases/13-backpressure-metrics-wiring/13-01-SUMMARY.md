---
phase: 13-backpressure-metrics-wiring
plan: 01
subsystem: websocket
tags: [websocket, tenant-id, backpressure, hub, tracking-maps]

# Dependency graph
requires:
  - phase: 08-websocket-dispatch
    provides: "ExecutorHub with hint dispatch, grace periods, and result handling"
  - phase: 09.1-integration-metrics-polish
    provides: "hintTenants map for tenant_id propagation to HintsAcked metric"
provides:
  - "TenantID field on ResultMessage (server-injected via json:\"-\" tag)"
  - "jobTenants map (jobID->tenantID) for result tenant_id injection"
  - "hintJobs map (hintID->jobID) for reverse-lookup cleanup"
  - "Complete tracking map cleanup in handleResult, handleHintAck, handleGraceExpiry"
affects: [13-02, wsResultHandler, QueueDepth metrics]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Server-side field injection with json:\"-\" tag for hub-only data"
    - "Parallel tracking maps with reverse lookup (hintJobs) for O(1) cleanup"

key-files:
  created: []
  modified:
    - "internal/wsconn/messages.go"
    - "internal/wsconn/hub.go"
    - "internal/wsconn/hub_test.go"

key-decisions:
  - "TenantID uses json:\"-\" tag -- server-injected, never serialized from executor wire protocol"
  - "hintJobs reverse-lookup map preferred over O(n) inflight iteration for cleanup"
  - "Removed buggy delete(hintTenants, jobID) in handleResult -- was no-op on hintID-keyed map"

patterns-established:
  - "Server-side injection pattern: hub enriches result messages before passing to handler"

requirements-completed: [BKPR-02, OBSV-03]

# Metrics
duration: 3min
completed: 2026-02-27
---

# Phase 13 Plan 01: Tenant ID Injection Summary

**Server-side tenant_id injection into ResultMessage via jobTenants tracking map with complete lifecycle cleanup across dispatch, ack, result, and grace expiry paths**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-27T05:42:19Z
- **Completed:** 2026-02-27T05:45:21Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments
- Added TenantID field to ResultMessage with `json:"-"` tag for server-side-only injection
- Implemented jobTenants and hintJobs tracking maps in hub for correct jobID-to-tenantID resolution
- Fixed existing bug where `delete(h.hintTenants, result.JobID)` was a no-op (hintTenants keyed by hintID, not jobID)
- Added complete tracking map cleanup in handleGraceExpiry and handleHintAck rejected paths
- Added 4 unit tests covering injection, missing tenant, grace expiry cleanup, and rejected ack cleanup

## Task Commits

Each task was committed atomically:

1. **Task 1: Add TenantID to ResultMessage and jobTenants map to hub** - `6a7d6f8` (feat)
2. **Task 2: Add unit tests for tenant_id injection and tracking map cleanup** - `07ea92c` (test)

## Files Created/Modified
- `internal/wsconn/messages.go` - Added TenantID field with `json:"-"` to ResultMessage
- `internal/wsconn/hub.go` - Added jobTenants/hintJobs maps, tenant_id injection in handleResult, cleanup in handleGraceExpiry/handleHintAck, fixed buggy hintTenants delete
- `internal/wsconn/hub_test.go` - Added 4 tests: injection, missing tenant, grace cleanup, rejected ack cleanup

## Decisions Made
- TenantID uses `json:"-"` tag so it is never serialized from executor wire protocol -- hub injects it server-side from jobTenants map
- Used hintJobs reverse-lookup map (hintID->jobID) for O(1) cleanup instead of iterating the inflight map
- Removed the incorrect `delete(h.hintTenants, result.JobID)` line in handleResult -- this was a bug since hintTenants is keyed by hintID not jobID; hintTenants cleanup correctly happens in handleHintAck

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Removed incorrect hintTenants delete in handleResult**
- **Found during:** Task 1 (handleResult modification)
- **Issue:** The existing `delete(h.hintTenants, result.JobID)` was a no-op because hintTenants is keyed by hintID, not jobID. Plan explicitly called this out.
- **Fix:** Removed the incorrect delete line. hintTenants is correctly cleaned in handleHintAck.
- **Files modified:** internal/wsconn/hub.go
- **Verification:** Build passes, all tests pass
- **Committed in:** 6a7d6f8 (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 bug fix -- explicitly called for in plan)
**Impact on plan:** Bug fix was part of the plan objective. No scope creep.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- ResultMessage now carries TenantID for downstream wsResultHandler to use for QueueDepth gauge decrement
- Plan 13-02 can wire the tenant_id from ResultMessage.TenantID into QueueDepth.WithLabelValues(tenantID).Dec()
- All tracking maps have complete lifecycle cleanup preventing memory leaks

---
*Phase: 13-backpressure-metrics-wiring*
*Completed: 2026-02-27*
