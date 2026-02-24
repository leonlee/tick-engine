---
phase: 01-schema-and-domain-foundation
plan: 01
subsystem: database
tags: [go, postgresql, goose, migrations, pgx, ulid, koanf, partitioning]

# Dependency graph
requires:
  - phase: none
    provides: "First phase - no prior dependencies"
provides:
  - "Go module with all Phase 1 dependencies (pgx, goose, ulid, koanf)"
  - "10 SQL migration files defining 9 core tables plus structural indexes"
  - "Hash-partitioned jobs and runs tables (16 partitions each)"
  - "Audit log immutability enforcement via PostgreSQL triggers"
  - "Embedded migrations FS for programmatic migration execution"
affects: [01-02, 01-03, phase-2, phase-3, phase-4, phase-5]

# Tech tracking
tech-stack:
  added: [pgx v5.8.0, goose v3.26.0, ulid v2.1.1, koanf v2.3.2, koanf/parsers/toml, koanf/providers/file, koanf/providers/env]
  patterns: [goose-compatible SQL migrations, embedded FS for migrations, hash partitioning by schedule_id, immutability triggers, soft delete with partial unique indexes]

key-files:
  created:
    - go.mod
    - go.sum
    - cmd/tick-engine/main.go
    - internal/storage/migrations/embed.go
    - internal/storage/migrations/20260221100000_create_tenants.sql
    - internal/storage/migrations/20260221100001_create_schedule_definitions.sql
    - internal/storage/migrations/20260221100002_create_schedule_states.sql
    - internal/storage/migrations/20260221100003_create_occurrences.sql
    - internal/storage/migrations/20260221100004_create_jobs.sql
    - internal/storage/migrations/20260221100005_create_runs.sql
    - internal/storage/migrations/20260221100006_create_leases.sql
    - internal/storage/migrations/20260221100007_create_dead_letters.sql
    - internal/storage/migrations/20260221100008_create_audit_log.sql
    - internal/storage/migrations/20260221100009_create_structural_indexes.sql
  modified: []

key-decisions:
  - "ULIDs stored as TEXT (26-char Crockford base32) for readability and correct B-tree sort order"
  - "timestamptz for all timestamp columns per PostgreSQL best practice"
  - "16 hash partitions for jobs and runs tables keyed on schedule_id"
  - "No tenant_id on leases table -- partition leases are system-level, job leases inherit tenant context"
  - "No FK from dead_letters to jobs (non-partitioned -> partitioned direction); enforced in app layer"
  - "FK from jobs/runs to tenants and schedule_definitions allowed (partitioned -> non-partitioned)"
  - "retry_config as JSONB in schedule_definitions, no standalone retry_policies table"
  - "Partial unique index on schedule_definitions(tenant_id, handler_ref) WHERE deleted_at IS NULL"

patterns-established:
  - "Goose SQL migrations with -- +goose Up/Down and StatementBegin/End for multi-statement blocks"
  - "Hash partitioning DDL pattern: parent table + 16 named partitions (p00-p15)"
  - "Composite PKs on partitioned tables include partition key (e.g., job_id + schedule_id)"
  - "Immutability triggers pattern: function + BEFORE UPDATE/DELETE triggers"
  - "Soft delete pattern: deleted_at TIMESTAMPTZ with partial unique indexes on active records"

requirements-completed: [FOUNDATION]

# Metrics
duration: 3min
completed: 2026-02-21
---

# Phase 1 Plan 1: Project Scaffold + SQL Migrations Summary

**Go module initialized with pgx/goose/ulid/koanf dependencies and 10 goose SQL migrations defining 9 tables (tenants, schedules, occurrences, jobs, runs, leases, dead_letters, audit_log) with hash partitioning and immutability triggers**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-21T12:56:11Z
- **Completed:** 2026-02-21T12:59:13Z
- **Tasks:** 2
- **Files modified:** 14

## Accomplishments
- Go module compiles with all 9 Phase 1 dependencies (pgx v5, pgxpool, stdlib, goose v3, ulid v2, koanf v2, koanf/toml, koanf/file, koanf/env)
- 10 SQL migration files with proper goose Up/Down annotations define the complete Phase 1 schema
- Jobs and runs tables use PARTITION BY HASH(schedule_id) with 16 partitions each for horizontal scale
- Audit log enforces immutability via PostgreSQL triggers preventing UPDATE and DELETE
- Structural indexes cover all PKs, FKs, unique constraints, and soft-delete partial indexes

## Task Commits

Each task was committed atomically:

1. **Task 1: Initialize Go module and install Phase 1 dependencies** - `e34c8a7` (feat)
2. **Task 2: Create all database migration SQL files** - `bd34595` (feat)

## Files Created/Modified
- `go.mod` - Go module definition with all Phase 1 dependencies
- `go.sum` - Dependency checksums
- `cmd/tick-engine/main.go` - Minimal main entry point with blank imports for dependency retention
- `internal/storage/migrations/embed.go` - Embedded FS for migration SQL files (//go:embed *.sql)
- `internal/storage/migrations/20260221100000_create_tenants.sql` - Tenants table with state, config JSONB
- `internal/storage/migrations/20260221100001_create_schedule_definitions.sql` - Schedule definitions with cron/interval/one_time types, retry_config JSONB, soft delete
- `internal/storage/migrations/20260221100002_create_schedule_states.sql` - Schedule state tracking with fire times, soft delete
- `internal/storage/migrations/20260221100003_create_occurrences.sql` - Occurrences with dedupe_key, generation, CONTEXT.md states
- `internal/storage/migrations/20260221100004_create_jobs.sql` - Jobs with 16 hash partitions, composite PK, FKs to tenants/schedule_definitions
- `internal/storage/migrations/20260221100005_create_runs.sql` - Runs with 16 hash partitions, FK to jobs on composite key
- `internal/storage/migrations/20260221100006_create_leases.sql` - Leases with fencing tokens, resource uniqueness
- `internal/storage/migrations/20260221100007_create_dead_letters.sql` - Dead letter queue with app-layer FK enforcement
- `internal/storage/migrations/20260221100008_create_audit_log.sql` - Audit log with immutability triggers
- `internal/storage/migrations/20260221100009_create_structural_indexes.sql` - 17 structural indexes across all tables

## Decisions Made
- Used timestamptz for all timestamp columns (PostgreSQL best practice for multi-timezone scheduling)
- Stored ULIDs as TEXT for readability and correct lexicographic sort in B-tree indexes
- Set 16 hash partitions as default (powers-of-2, tunable at deploy time)
- Omitted tenant_id from leases table since partition leases are system-level resources
- Skipped FK from dead_letters to jobs (non-partitioned to partitioned direction unsupported); app-layer enforcement
- Added FKs from jobs/runs to tenants and schedule_definitions (partitioned to non-partitioned is supported)
- Embedded retry_config as JSONB in schedule_definitions rather than a standalone table
- Added partial unique index on (tenant_id, handler_ref) WHERE deleted_at IS NULL for active schedule uniqueness

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Go module compiles and all dependencies are locked in go.sum
- Schema is ready for domain type generation (Plan 01-02) and migration runner implementation (Plan 01-03)
- All entity states follow CONTEXT.md authoritative definitions (not concepts.md)
- Partition model (16 hash partitions by schedule_id) is ready for lease infrastructure (Phase 2)

## Self-Check: PASSED

- All 14 created files exist on disk
- Both task commits found in git log (e34c8a7, bd34595)
- `go build ./...` passes

---
*Phase: 01-schema-and-domain-foundation*
*Completed: 2026-02-21*
