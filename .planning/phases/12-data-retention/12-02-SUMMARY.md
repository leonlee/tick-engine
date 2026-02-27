---
phase: 12-data-retention
plan: 02
subsystem: scheduler
tags: [retention, reaper, lifecycle, lease, purge, metrics]

requires:
  - phase: 12-data-retention
    provides: ReaperStore interface with 5 purge methods, RetentionConfig, retention metrics
  - phase: 05-lease-management
    provides: LeaseStore with partition-based CAS lease acquisition
provides:
  - Reaper lifecycle with Run/Stop, lease-based leader election, batched purge orchestration
  - AcquireNamed method on LeaseStore for arbitrary resource leases
  - LeaseAcquirer interface for dependency inversion
  - main.go wiring with correct startup/shutdown ordering
affects: []

tech-stack:
  added: []
  patterns: [lease-based-leader-election, exported-try-method-for-testing, fk-safe-purge-order]

key-files:
  created:
    - internal/retention/reaper.go
    - internal/retention/reaper_test.go
  modified:
    - internal/partition/lease_store.go
    - internal/partition/lease_store_test.go
    - cmd/tick-engine/main.go
    - scripts/check-bare-slog.sh

key-decisions:
  - "AcquireNamed parameterizes resource_type and resource_id (same CAS SQL pattern as Acquire)"
  - "Reaper uses exported TryPurge for testability without needing to run the ticker loop"
  - "Purge order: runs -> jobs -> dependencies -> dead_letters -> audit_log (FK-safe)"
  - "Reaper shutdown positioned after DAG sweep and before recovery scanner in main.go"
  - "No immediate startup purge: ticker fires after first interval (time.NewTicker behavior)"

patterns-established:
  - "Lease-based leader election: AcquireNamed + ErrLeaseHeldByOther for non-partition singleton coordination"
  - "FK-safe purge ordering: child rows before parent rows to avoid FK constraint violations"

requirements-completed: [RETN-01, RETN-02]

duration: 4min
completed: 2026-02-27
---

# Phase 12 Plan 02: Reaper Lifecycle Summary

**Reaper with lease-based leader election, batched FK-safe purge orchestration, metrics emission, and main.go wiring with ordered shutdown**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-27T02:58:40Z
- **Completed:** 2026-02-27T03:02:31Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- AcquireNamed method on LeaseStore enabling arbitrary resource lease acquisition (reaper, future singletons)
- Reaper lifecycle with configurable interval, lease guard, batched purge in FK-safe order (runs -> jobs -> deps -> dead_letters -> audit_log)
- TTL=0 skips entity, MaxBatchesPerCycle caps iterations, BatchSleepMs throttles between batches
- RetentionRowsDeleted counter and RetentionPurgeDuration histogram emitted per cycle with summary log
- main.go wiring: reaper starts after DAG sweep, stops after DAG sweep but before recovery scanner and lease manager
- check-bare-slog.sh coverage for reaper.go correlation logging

## Task Commits

Each task was committed atomically:

1. **Task 1: AcquireNamed on LeaseStore and Reaper lifecycle** - `af0323c` (feat)
2. **Task 2: Wire Reaper into main.go and update bare-slog check** - `63a63ee` (feat)

## Files Created/Modified
- `internal/retention/reaper.go` - Reaper struct with Run/TryPurge lifecycle, lease-based leader election, batched purge loop, metrics emission
- `internal/retention/reaper_test.go` - 6 unit tests: purge order, lease skip, TTL=0 skip, max batches cap, context cancel, metrics
- `internal/partition/lease_store.go` - AcquireNamed method for arbitrary resource_type/resource_id leases
- `internal/partition/lease_store_test.go` - 3 integration tests: new resource, re-acquire same holder, reject held by other
- `cmd/tick-engine/main.go` - Section 6.9 reaper wiring, shutdown ordering after DAG sweep before recovery
- `scripts/check-bare-slog.sh` - Added reaper.go to HOT_PATH_FILES array

## Decisions Made
- AcquireNamed uses same INSERT...ON CONFLICT CAS pattern as Acquire but parameterizes resource_type/resource_id
- Reaper exposes TryPurge publicly for testing without running the ticker loop
- Purge order: runs -> jobs -> dependencies -> dead_letters -> audit_log (FK-safe, runs reference jobs)
- Reaper shutdown positioned after DAG sweep stop and before recovery scanner stop (uses leases, must stop before lease manager)
- No immediate startup purge: time.NewTicker fires after first interval elapses

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Data retention feature is complete end-to-end (Plan 01: store/config/metrics, Plan 02: lifecycle/wiring)
- Reaper runs automatically with engine startup, configurable via RetentionConfig
- Phase 12 is the final phase of the v1.1 milestone

## Self-Check: PASSED

All files and commits verified:
- internal/retention/reaper.go: FOUND
- internal/retention/reaper_test.go: FOUND
- internal/partition/lease_store.go: FOUND (contains AcquireNamed)
- cmd/tick-engine/main.go: FOUND (contains retention.NewReaper)
- scripts/check-bare-slog.sh: FOUND (contains reaper.go)
- Commit af0323c: FOUND
- Commit 63a63ee: FOUND

---
*Phase: 12-data-retention*
*Completed: 2026-02-27*
