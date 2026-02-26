---
phase: 09-dag-runtime-resolution
plan: 01
subsystem: domain, database, repository, config
tags: [dag, fsm, job-states, pending_deps, dep_failed, job_dependencies, gate-mode, pgx]

# Dependency graph
requires:
  - phase: 07-two-tier-time-wheel
    provides: JobStateSkipped terminal state and FSM pattern
  - phase: 05-dispatcher
    provides: Job domain model, JobRepository interface, scanJobRow pattern
provides:
  - pending_deps and dep_failed job states with FSM transitions
  - job_dependencies table with per-edge gate configuration (all/any/threshold)
  - JobDependencyRepository interface and PgJobDependencyRepository implementation
  - DAGConfig section with dep_timeout_default, sweep_interval, max_cascade_depth
  - SQL migration for dependency tracking columns (dep_timeout_ms, dep_metadata) on jobs
affects: [09-02-PLAN, 09-03-PLAN, dag-resolver, dep-timeout-sweep, control-plane-force-resolve]

# Tech tracking
tech-stack:
  added: []
  patterns: [per-edge gate configuration, dependency edge repository, timeout sweep query]

key-files:
  created:
    - internal/storage/migrations/20260225200001_add_dag_resolution.sql
    - internal/repository/job_dependency.go
    - internal/repository/job_dependency_test.go
  modified:
    - internal/domain/job.go
    - internal/domain/job_test.go
    - internal/config/config.go
    - config.toml

key-decisions:
  - "No foreign keys from job_dependencies to jobs (hash-partitioned table, consistent with dead_letters Phase 1 decision)"
  - "Per-edge gate_mode stored in job_dependencies (not per-job), matching user locked decision"
  - "validateEdge validates gate_mode and threshold_count > 0 at insertion time (fail fast)"

patterns-established:
  - "scanDependencyEdge/scanDependencyEdges helpers following existing scanJobRow convention"
  - "validateGateMode + validateEdge for edge validation before DB insertion"
  - "Integration test stubs with t.Skip for DB-dependent repository tests"

requirements-completed: [DAG-01, DAG-02, DAG-03]

# Metrics
duration: 4min
completed: 2026-02-26
---

# Phase 9 Plan 01: DAG Domain Foundation Summary

**Job FSM extended with pending_deps/dep_failed states, job_dependencies table with per-edge gate config, JobDependencyRepository with 5 query methods, and DAGConfig for timeout/sweep settings**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-26T00:57:36Z
- **Completed:** 2026-02-26T01:01:38Z
- **Tasks:** 2
- **Files modified:** 7

## Accomplishments
- Job FSM extended with pending_deps (non-terminal) and dep_failed (terminal) states with correct transitions
- SQL migration creating job_dependencies table, indexes, dep_timeout_ms/dep_metadata columns, and partial index for timeout sweep
- JobDependencyRepository interface with 5 methods fully implemented in PgJobDependencyRepository
- DAGConfig section in config with dep_timeout_default (30m), sweep_interval (10s), max_cascade_depth (100)

## Task Commits

Each task was committed atomically:

1. **Task 1: Extend Job FSM with pending_deps and dep_failed states, add DB migration** - TDD
   - `d3d1fe1` (test: failing tests for new job states)
   - `6633d44` (feat: implement states, migration, config)
2. **Task 2: JobDependencyRepository interface and pgx implementation** - TDD
   - `2d66a51` (test: failing tests for repository)
   - `cef8b85` (feat: implement repository interface and pgx queries)

## Files Created/Modified
- `internal/domain/job.go` - Added JobStatePendingDeps, JobStateDepFailed constants and FSM transitions
- `internal/domain/job_test.go` - Added 6 new transition test cases (3 valid, 3 invalid) + terminal state test for dep_failed
- `internal/storage/migrations/20260225200001_add_dag_resolution.sql` - job_dependencies table, indexes, dep_timeout_ms/dep_metadata columns, partial index
- `internal/repository/job_dependency.go` - JobDependencyRepository interface, PgJobDependencyRepository, DependencyEdge, PendingDepsJob types
- `internal/repository/job_dependency_test.go` - Struct field tests, constructor test, gate mode/edge validation tests, integration stubs
- `internal/config/config.go` - DAGConfig struct, defaults, env var mapping
- `config.toml` - [dag] section with commented defaults

## Decisions Made
- No foreign keys from job_dependencies to jobs table -- jobs is hash-partitioned (composite PK of job_id + schedule_id), and cross-partition FKs create complexity. Consistent with dead_letters approach from Phase 1.
- Per-edge gate_mode stored in job_dependencies rather than per-job, matching user locked decision for maximum flexibility.
- Gate mode and threshold validation happens at insertion time via validateEdge, failing fast before DB writes.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Domain foundation complete: pending_deps/dep_failed states, job_dependencies table, repository, config
- Plan 02 (DependencyResolver) can now build resolution logic on top of this foundation
- Plan 03 (DepTimeoutSweep) can use FindPendingDepsJobsPastDeadline and DAGConfig.SweepInterval

## Self-Check: PASSED

All 8 files verified present. All 4 commits verified in git log.

---
*Phase: 09-dag-runtime-resolution*
*Completed: 2026-02-26*
