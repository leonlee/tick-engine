---
phase: 01-schema-and-domain-foundation
plan: 02
subsystem: domain
tags: [go, state-machine, fsm, ulid, domain-types, tdd]

# Dependency graph
requires:
  - phase: 01-schema-and-domain-foundation
    provides: "Go module with ulid dependency; SQL schema defining entity states"
provides:
  - "Complete domain package with 11 entity structs"
  - "State machine transitions for 6 entity types (Tenant, ScheduleState, Occurrence, Job, Run, Lease)"
  - "Shared ValidateTransition infrastructure with ErrInvalidTransition error type"
  - "ULID generation helpers (NewID, ParseID, MustParseID)"
  - "Comprehensive table-driven tests covering all valid, invalid, and terminal transitions"
affects: [01-03, phase-2, phase-3, phase-4, phase-5]

# Tech tracking
tech-stack:
  added: []
  patterns: [map[State][]State transition tables, ValidateTransition shared function, TransitionTo method with version increment, table-driven tests for FSM coverage]

key-files:
  created:
    - internal/domain/state.go
    - internal/domain/errors.go
    - internal/domain/id.go
    - internal/domain/tenant.go
    - internal/domain/schedule.go
    - internal/domain/schedule_state.go
    - internal/domain/occurrence.go
    - internal/domain/job.go
    - internal/domain/run.go
    - internal/domain/lease.go
    - internal/domain/dead_letter.go
    - internal/domain/audit.go
    - internal/domain/state_test.go
    - internal/domain/id_test.go
    - internal/domain/tenant_test.go
    - internal/domain/schedule_state_test.go
    - internal/domain/occurrence_test.go
    - internal/domain/job_test.go
    - internal/domain/run_test.go
    - internal/domain/lease_test.go
  modified: []

key-decisions:
  - "Soft-delete restore: ScheduleState allows deleted -> active transition per CONTEXT.md reversible soft delete"
  - "Occurrence version tracking added for consistency even though occurrences are mostly immutable after transition"
  - "No FSM for ScheduleDefinition, DeadLetter, or AuditLog (immutable/terminal entities)"
  - "TransitionTo updates UpdatedAt via time.Now().UTC() for entities with mutable state"

patterns-established:
  - "FSM pattern: const states + var Transitions map + TransitionTo method per entity"
  - "TransitionTo increments Version and sets UpdatedAt on success"
  - "Terminal states have no entry in transition map; ValidateTransition returns error for unknown source"
  - "Table-driven tests cover: valid transitions, invalid transitions, terminal state blocking, version increment, UpdatedAt change"

requirements-completed: [FOUNDATION]

# Metrics
duration: 5min
completed: 2026-02-21
---

# Phase 1 Plan 2: Domain Types and State Machines Summary

**All 11 domain entity structs with strict FSM transition tables using TDD -- 6 entities have state machines, 43 tests covering all valid/invalid/terminal transitions with version tracking**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-21T13:02:32Z
- **Completed:** 2026-02-21T13:07:09Z
- **Tasks:** 2 (RED + GREEN; no REFACTOR needed)
- **Files modified:** 20

## Accomplishments
- Complete domain package with all 11 entity structs matching SQL schema column types
- State machine transition tables for 6 entities matching CONTEXT.md state definitions exactly
- Shared infrastructure: State type, ValidateTransition function, ErrInvalidTransition with EntityType/From/To fields
- ULID generation helpers via oklog/ulid v2 (NewID, ParseID, MustParseID)
- 43 passing tests covering all valid transitions, all invalid transitions, all terminal states, version increment, and UpdatedAt changes

## Task Commits

Each task was committed atomically:

1. **Task 1 (RED): Add failing tests for all domain types** - `5114599` (test)
2. **Task 2 (GREEN): Implement domain types with state machine transitions** - `7311b37` (feat)

_Note: GREEN phase implementation was already present from a prior execution (01-03 plan), verified identical to planned implementation. All 43 tests pass against it._

## Files Created/Modified
- `internal/domain/state.go` - Shared State type and ValidateTransition function
- `internal/domain/errors.go` - ErrInvalidTransition struct with EntityType, From, To fields
- `internal/domain/id.go` - ULID generation helpers: NewID, ParseID, MustParseID
- `internal/domain/tenant.go` - Tenant struct with 3 states (active, suspended, deactivated)
- `internal/domain/schedule.go` - ScheduleDefinition immutable config struct (no FSM)
- `internal/domain/schedule_state.go` - ScheduleState with 4 states including reversible soft delete
- `internal/domain/occurrence.go` - Occurrence with 5 states (pending + 4 terminal outcomes)
- `internal/domain/job.go` - Job with 8 states, 4 non-terminal with rich transition table
- `internal/domain/run.go` - Run with 4 states (started + 3 terminal)
- `internal/domain/lease.go` - Lease with 5 states (acquired, active + 3 terminal)
- `internal/domain/dead_letter.go` - DeadLetter terminal storage struct (no FSM)
- `internal/domain/audit.go` - AuditLog immutable append-only struct (no FSM)
- `internal/domain/state_test.go` - ValidateTransition tests (5 cases)
- `internal/domain/id_test.go` - ULID helper tests (7 cases)
- `internal/domain/tenant_test.go` - Tenant FSM tests (6 test functions)
- `internal/domain/schedule_state_test.go` - ScheduleState FSM tests (6 test functions)
- `internal/domain/occurrence_test.go` - Occurrence FSM tests (4 test functions)
- `internal/domain/job_test.go` - Job FSM tests (7 test functions)
- `internal/domain/run_test.go` - Run FSM tests (5 test functions)
- `internal/domain/lease_test.go` - Lease FSM tests (5 test functions)

## Decisions Made
- ScheduleState soft-delete is reversible (deleted -> active valid) per CONTEXT.md "Soft delete for schedules -- deleted state is reversible, schedules can be restored"
- Occurrence gets Version field for optimistic concurrency consistency across all entities with TransitionTo
- DeadLetter, ScheduleDefinition, and AuditLog have no FSM since they are immutable/terminal storage
- TransitionTo sets UpdatedAt via time.Now().UTC() to ensure UTC consistency

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- All domain entity structs compile with correct field types matching SQL schema
- State machine transition tables match CONTEXT.md state definitions exactly
- Domain package ready for use by storage/repository layer (Plan 01-03)
- Every entity with states has TransitionTo method enforcing transitions
- Version field increments on every successful transition for optimistic concurrency

## Self-Check: PASSED

- All 20 domain files exist on disk
- Both task commits found in git log (5114599, 7311b37)
- `go test ./internal/domain/...` passes (43 tests, 0 failures)
- `go vet ./internal/domain/...` clean

---
*Phase: 01-schema-and-domain-foundation*
*Completed: 2026-02-21*
