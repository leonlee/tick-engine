---
phase: 01-schema-and-domain-foundation
verified: 2026-02-21T00:00:00Z
status: human_needed
score: 4/5 must-haves verified
gaps:
human_verification:
  - test: "Run database migrations forward and backward against a real PostgreSQL instance"
    expected: "goose provider applies all 10 migrations cleanly, schema matches plan (all 9 tables with correct columns, constraints, and 16 partitions each for jobs/runs); rollback removes all objects in reverse order without errors"
    why_human: "No PostgreSQL instance available in automated verification; migration SQL is structurally correct but actual CREATE TABLE execution, FK constraint resolution, trigger registration, and partition creation require a live database"
---

# Phase 1: Schema and Domain Foundation Verification Report

**Phase Goal:** The database schema and Go domain layer exist as the single source of truth that all subsequent phases build on
**Verified:** 2026-02-21
**Status:** human_needed (4/5 truths verified; 1 requires live PostgreSQL)
**Re-verification:** No — initial verification

---

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | All 9 core database tables exist with correct columns, constraints, partial indexes, and foreign keys | VERIFIED | All 9 CREATE TABLE statements confirmed in migration files; FKs present; partial unique index on schedule_definitions(tenant_id, handler_ref) WHERE deleted_at IS NULL; PARTITION BY HASH with 16 partitions for jobs and runs |
| 2 | Go domain structs for all entities compile and include state machine enums, validation logic, and ULID-based ID generation | VERIFIED | `go build ./...` passes; 11 structs confirmed; 6 FSMs wired through ValidateTransition; all tests pass (43 domain, 12 config) |
| 3 | Database migrations run forward and backward cleanly against a real PostgreSQL instance via goose | ? UNCERTAIN | Migration SQL is structurally correct with proper goose Up/Down annotations; goose.NewProvider with DialectPostgres wired to migrations.FS; cannot verify actual execution without live PostgreSQL |
| 4 | Connection pool initializes with separate pools for lease renewals vs. general queries | VERIFIED | pool.go creates two distinct pgxpool.Pool instances via pgxpool.NewWithConfig; general pool (MaxConns=25, MinConns=5, HealthCheckPeriod=30s); lease pool (MaxConns=5, MinConns=2, HealthCheckPeriod=10s) |
| 5 | Application configuration loads from environment/file with defaults for all required settings | VERIFIED | config.go uses koanf.New(".") with file.Provider (TOML) + env.Provider (TICK_ prefix); applyDefaults() covers all 12 fields; Validate() catches empty URL, invalid partition_count, renew_interval >= ttl, invalid log level; all 12 config tests pass |

**Score:** 4/5 truths verified (1 requires human with live database)

---

## Required Artifacts

### Plan 01-01: Project Scaffold + SQL Migrations

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `go.mod` | Go module with all Phase 1 dependencies | VERIFIED | Contains github.com/jackc/pgx/v5, pressly/goose/v3, oklog/ulid/v2, knadh/koanf/v2, koanf/parsers/toml, koanf/providers/file, koanf/providers/env |
| `internal/storage/migrations/embed.go` | Embedded FS for migration SQL files | VERIFIED | Contains `//go:embed *.sql` directive; exports `var FS embed.FS` |
| `internal/storage/migrations/20260221100000_create_tenants.sql` | Tenants table DDL | VERIFIED | CREATE TABLE tenants with state, config JSONB, version BIGINT, timestamptz timestamps |
| `internal/storage/migrations/20260221100004_create_jobs.sql` | Jobs table with hash partitioning | VERIFIED | PARTITION BY HASH(schedule_id) with 16 named partition tables (jobs_p00..jobs_p15); composite PK (job_id, schedule_id) |
| `internal/storage/migrations/20260221100008_create_audit_log.sql` | Audit log with immutability triggers | VERIFIED | Contains prevent_audit_modification() function + two BEFORE triggers (UPDATE, DELETE) |

### Plan 01-02: Domain Types + State Machines

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/domain/state.go` | Shared State type, ValidateTransition function | VERIFIED | State type defined as string; ValidateTransition(entityType, transitions, from, to) returns nil or *ErrInvalidTransition |
| `internal/domain/errors.go` | ErrInvalidTransition with EntityType, From, To fields | VERIFIED | Struct with EntityType string, From State, To State; Error() includes all three fields |
| `internal/domain/id.go` | ULID generation helpers | VERIFIED | NewID() via ulid.Make(), ParseID(), MustParseID() all present |
| `internal/domain/job.go` | Job struct with 8 states and FSM transitions | VERIFIED | JobStateQueued/Running/Paused/Cancelled/TimedOut/Succeeded/Failed/DeadLettered; JobTransitions map; TransitionTo increments Version and sets UpdatedAt |
| `internal/domain/lease.go` | Lease struct with 5 states and FSM transitions | VERIFIED | LeaseStateAcquired/Active/Released/Expired/Fenced; LeaseTransitions map; TransitionTo present |
| `internal/domain/tenant.go` | Tenant struct with 3 states and FSM transitions | VERIFIED | TenantStateActive/Suspended/Deactivated; TenantTransitions map; TransitionTo present |
| `internal/domain/job_test.go` | Tests for all Job state transitions | VERIFIED | TestJobTransitionTo_ValidTransitions (11 cases), InvalidTransitions (13 cases), TerminalStates (4 states x 8 targets), VersionIncrements, UpdatedAtChanges, StateChangesToTarget |

### Plan 01-03: Configuration + Storage Infrastructure

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/config/config.go` | Config struct, Load, Validate functions | VERIFIED | Config/DBConfig/LeaseConfig/LogConfig/SchedulerConfig structs; Load() with koanf; envCallback; applyDefaults(); Validate() with errors.Join |
| `internal/config/config_test.go` | Unit tests for config loading and validation | VERIFIED | 12 tests: TestLoad_ValidTOML, _EnvOverridesToml, _MissingRequiredURL, _InvalidValues (4 cases), _DefaultsApplied, _MultipleValidationErrors, _EnvOnlyConfig, _ExplicitPathMissing, TestEnvCallback, TestValidate_DirectPartitionCountZero, TestValidate_PowerOfTwo |
| `internal/storage/postgres/pool.go` | Dual connection pool initialization | VERIFIED | Pools struct with General and Lease *pgxpool.Pool; NewPools creates both via pgxpool.NewWithConfig; Ping both; Close() method; falls back to URL if LeasePoolURL empty |
| `internal/storage/postgres/migrate.go` | Goose migration runner using Provider API | VERIFIED | RunMigrations and RollbackMigrations both use goose.NewProvider(DialectPostgres, db, migrations.FS); imports _ "github.com/jackc/pgx/v5/stdlib" |
| `config.toml` | Default configuration file | VERIFIED | Contains [db], [lease], [log], [scheduler] sections with all documented defaults |

---

## Key Link Verification

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| `internal/storage/migrations/embed.go` | `internal/storage/migrations/*.sql` | `//go:embed *.sql` directive | VERIFIED | Confirmed in embed.go line 5 |
| `internal/domain/job.go` | `internal/domain/state.go` | ValidateTransition() call in TransitionTo | VERIFIED | All 6 FSM entities call ValidateTransition() |
| `internal/domain/errors.go` | `internal/domain/state.go` | ErrInvalidTransition returned by ValidateTransition | VERIFIED | state.go creates and returns *ErrInvalidTransition |
| `internal/domain/id.go` | `github.com/oklog/ulid/v2` | ulid.Make() for ID generation | VERIFIED | NewID() calls ulid.Make() directly |
| `internal/config/config.go` | `github.com/knadh/koanf/v2` | koanf.New, file.Provider, env.Provider | VERIFIED | koanf.New(".") on line 69; file.Provider and env.Provider both loaded |
| `internal/storage/postgres/pool.go` | `github.com/jackc/pgx/v5/pgxpool` | pgxpool.NewWithConfig for both pools | VERIFIED | Called on lines 38 and 64 for general and lease pools |
| `internal/storage/postgres/migrate.go` | `internal/storage/migrations` | migrations.FS embedded filesystem | VERIFIED | migrations.FS passed to goose.NewProvider on lines 30 and 60 |
| `internal/storage/postgres/migrate.go` | `github.com/pressly/goose/v3` | goose.NewProvider with DialectPostgres | VERIFIED | goose.NewProvider(goose.DialectPostgres, db, migrations.FS) on lines 27 and 57 |

---

## Requirements Coverage

Phase 1 declares no v1 requirements (FOUNDATION only — foundational infrastructure enabling all other requirements). No REQUIREMENTS.md requirement IDs are mapped to Phase 1 in the traceability table. All 32 v1 requirements are mapped to Phases 2-9.

| Requirement | Source Plan | Status |
|-------------|-------------|--------|
| FOUNDATION (internal marker) | 01-01, 01-02, 01-03 | SATISFIED — infrastructure exists for all dependent phases |

No orphaned requirements: REQUIREMENTS.md traceability table maps zero IDs to Phase 1.

---

## Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| `internal/storage/migrations/20260221100003_create_occurrences.sql` | (table def) | Missing `version BIGINT NOT NULL DEFAULT 1` column | Warning | The `Occurrence` Go domain struct has a `Version int64` field that TransitionTo() increments, but no backing DB column exists. When a repository layer is added in a future phase, this will require either a new migration to add the column or removal of the Version field from the struct. Not a compile-time problem, but a schema/domain divergence that should be resolved before Phase 4 (occurrence materialization). |

No blocker anti-patterns found. No TODO/FIXME/PLACEHOLDER comments. No empty handler stubs. No static return-only API routes.

---

## Human Verification Required

### 1. Forward Migration Run Against Real PostgreSQL

**Test:** Point goose at a fresh PostgreSQL database (any version >= 14) and run `RunMigrations(ctx, dsn)` or `goose up` against all 10 migration files.

**Expected:**
- All 10 migrations apply in order without error
- `goose_db_version` table shows version 20260221100009
- Tables exist: tenants, schedule_definitions, schedule_states, occurrences, jobs, runs, leases, dead_letters, audit_log
- `\d+ jobs` shows 16 partition tables (jobs_p00..jobs_p15) with HASH partitioning on schedule_id
- `\d+ runs` shows 16 partition tables (runs_p00..runs_p15) with HASH partitioning on schedule_id
- `\df prevent_audit_modification` shows the trigger function
- `\d audit_log` shows two triggers: audit_log_no_update, audit_log_no_delete
- INSERT to audit_log succeeds; UPDATE and DELETE raise exceptions
- Partial unique index is visible: `\di` shows idx_schedule_definitions_tenant_handler_active

**Why human:** No PostgreSQL instance available during automated verification. Migration SQL is structurally correct and goose Provider API is properly wired, but execution requires a live database to confirm FK resolution order, trigger registration, partition creation, and index creation all succeed.

### 2. Backward Migration Rollback

**Test:** After forward migration, run `RollbackMigrations` 10 times (once per migration) or `goose down-to 0`.

**Expected:**
- All 10 migrations roll back cleanly in reverse order
- Partitions dropped before parent tables (p15..p00 then jobs/runs)
- Triggers and functions dropped before audit_log table
- Database returns to clean state with no tick-engine tables

**Why human:** Same reason as above — requires live PostgreSQL.

---

## Observations

### Schema/Domain Divergence: occurrences.version

The `occurrences` SQL table (migration 20260221100003) has no `version` column. The Go `Occurrence` domain struct has `Version int64` and `TransitionTo()` increments it. RESEARCH.md explicitly lists mutable entities as "schedules, schedule_states, jobs, runs, leases" — occurrences were not classified as requiring a version column.

The SUMMARY.md for Plan 01-02 notes this as an intentional decision: "Occurrence version tracking added for consistency even though occurrences are mostly immutable after transition."

This divergence is benign at Phase 1 scope (no repository layer yet), but will require resolution before Phase 4 (occurrence materialization) introduces DB read/write of occurrences. Recommend either:
1. Add a migration in Phase 4 to add `version BIGINT NOT NULL DEFAULT 1` to occurrences, or
2. Remove `Version` from the `Occurrence` struct if optimistic concurrency is not needed for occurrences (they transition once from pending to a terminal state)

### Go Module Version

`go.mod` specifies `go 1.25.0`. As of February 2026 this is a future Go version. This is consistent with the development environment but worth noting for CI/CD compatibility.

---

## Gaps Summary

No gaps blocking goal achievement. The single unverified truth (migrations against real PostgreSQL) is a human verification item, not a codebase deficiency. All code that can be verified programmatically passes.

The phase goal — "The database schema and Go domain layer exist as the single source of truth that all subsequent phases build on" — is substantively achieved:
- Schema: 10 SQL migrations with all 9 tables, correct constraints, hash partitioning, immutability triggers, and structural indexes
- Domain layer: 11 structs, 6 FSMs, ULID IDs, all compiling and test-passing
- Infrastructure: dual connection pools, goose migration runner, TOML+env config all implemented and tested

---

_Verified: 2026-02-21_
_Verifier: Claude (gsd-verifier)_
