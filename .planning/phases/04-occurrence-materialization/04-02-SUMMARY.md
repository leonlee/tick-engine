---
phase: 04-occurrence-materialization
plan: 02
subsystem: database
tags: [pgx, repository, idempotency, on-conflict, materialization]

# Dependency graph
requires:
  - phase: 01-schema-domain-foundation
    provides: "Domain types (Occurrence, Job), DB schema with dedupe_key UNIQUE and idempotency_key index"
  - phase: 03-schedule-management-api
    provides: "ScheduleRepository pattern with pgx, JSONB marshal/unmarshal helpers, scanScheduleRow pattern"
provides:
  - "OccurrenceRepository interface with InsertInTx, QueryDueSchedules, AdvanceCheckpointInTx"
  - "JobRepository interface with InsertInTx"
  - "DueSchedule struct pairing ScheduleDefinition + ScheduleState"
  - "DedupeKey and JobIdempotencyKey deterministic key generation functions"
affects: [04-03-materializer-loop, 05-job-execution]

# Tech tracking
tech-stack:
  added: []
  patterns: ["ON CONFLICT DO NOTHING for DB-level idempotency", "InTx methods accepting pgx.Tx for caller-managed transactions", "Partition-scoped queries for materialization"]

key-files:
  created:
    - internal/repository/occurrence.go
    - internal/repository/job.go
    - internal/repository/keys.go
  modified:
    - internal/domain/occurrence.go
    - internal/domain/job.go

key-decisions:
  - "PartitionID added to Occurrence and Job domain structs to match DB schema (partition_id column from migration 20260221100010)"
  - "Key generation functions in separate keys.go for shared access by repository and materializer layers"
  - "AdvanceCheckpointInTx validates RowsAffected for correctness (error if no matching schedule_state found)"

patterns-established:
  - "ON CONFLICT DO NOTHING idempotency: InsertInTx returns (bool, error) where bool indicates whether row was newly inserted"
  - "DueSchedule composite struct: pairs definition + state for materialization, avoids separate lookups"

requirements-completed: [EXEC-06]

# Metrics
duration: 2min
completed: 2026-02-23
---

# Phase 04 Plan 02: Occurrence and Job Repository Summary

**OccurrenceRepository and JobRepository with ON CONFLICT DO NOTHING idempotent inserts, due-schedule partition query, and deterministic dedupe key generation for EXEC-06**

## Performance

- **Duration:** 2 min
- **Started:** 2026-02-23T14:16:28Z
- **Completed:** 2026-02-23T14:18:28Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- OccurrenceRepository with InsertInTx (idempotent via dedupe_key), QueryDueSchedules (partition-scoped join query), and AdvanceCheckpointInTx (atomic checkpoint advancement)
- JobRepository with InsertInTx (idempotent via idempotency_key + schedule_id unique index)
- DedupeKey ("{schedule_id}:{unix_seconds}") and JobIdempotencyKey ("job:{schedule_id}:{occurrence_id}") deterministic key helpers
- PartitionID field added to Occurrence and Job domain structs to match DB partition_id column

## Task Commits

Each task was committed atomically:

1. **Task 1: Create OccurrenceRepository with idempotent inserts and due-schedule query** - `acfec52` (feat)
2. **Task 2: Create JobRepository with idempotent inserts** - `b1b57f7` (feat)

**Plan metadata:** pending (docs: complete plan)

## Files Created/Modified
- `internal/repository/occurrence.go` - OccurrenceRepository interface + pgx implementation with InsertInTx, QueryDueSchedules, AdvanceCheckpointInTx
- `internal/repository/job.go` - JobRepository interface + pgx implementation with InsertInTx
- `internal/repository/keys.go` - DedupeKey and JobIdempotencyKey deterministic key generation
- `internal/domain/occurrence.go` - Added PartitionID field to Occurrence struct
- `internal/domain/job.go` - Added PartitionID field to Job struct

## Decisions Made
- Added PartitionID to Occurrence and Job domain structs: DB schema has partition_id column (migration 20260221100010) but domain structs were missing the field. Required for repository INSERT statements.
- Key generation functions placed in keys.go (not occurrence.go or job.go): shared access needed by both repository layer and upcoming materializer service.
- AdvanceCheckpointInTx returns error (not silent no-op) when RowsAffected is 0: indicates data integrity issue (schedule_state row not found for the given schedule_id + partition_id).

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Added PartitionID to Occurrence and Job domain structs**
- **Found during:** Task 1 (OccurrenceRepository implementation)
- **Issue:** Plan specifies INSERT INTO occurrences with partition_id column, but domain.Occurrence struct had no PartitionID field. Same for domain.Job.
- **Fix:** Added `PartitionID int` field to both Occurrence and Job structs in the domain package.
- **Files modified:** internal/domain/occurrence.go, internal/domain/job.go
- **Verification:** `go build ./internal/...` compiles cleanly
- **Committed in:** acfec52 (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 blocking)
**Impact on plan:** Essential for correctness -- repository code cannot reference partition_id without the domain struct field. No scope creep.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- OccurrenceRepository and JobRepository are ready for use by the Materializer service (Plan 03)
- QueryDueSchedules provides the partition-scoped schedule scan the materialization loop needs
- AdvanceCheckpointInTx provides atomic checkpoint advancement within transactions
- DedupeKey and JobIdempotencyKey provide deterministic keys for EXEC-06 exactly-once guarantee

## Self-Check: PASSED

All created files verified on disk. All commit hashes verified in git log.

---
*Phase: 04-occurrence-materialization*
*Completed: 2026-02-23*
