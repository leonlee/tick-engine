---
phase: 01-schema-and-domain-foundation
plan: 03
subsystem: database
tags: [go, postgresql, koanf, toml, pgxpool, goose, connection-pooling, config]

# Dependency graph
requires:
  - phase: 01-01
    provides: "Go module with all Phase 1 dependencies and embedded migration FS"
provides:
  - "Config loading from TOML with TICK_ env var overrides and fail-fast validation"
  - "Dual pgxpool connection pools (general + lease) with configurable sizing"
  - "Goose Provider API migration runner with embedded SQL filesystem"
  - "Default config.toml with all sections and documented defaults"
affects: [01-02, phase-2, phase-3, phase-4, phase-5]

# Tech tracking
tech-stack:
  added: []
  patterns: [koanf TOML+env config loading, smart env callback for nested keys, dual pgxpool pattern, goose Provider API with sql.Open pgx driver]

key-files:
  created:
    - internal/config/config.go
    - internal/config/config_test.go
    - internal/storage/postgres/pool.go
    - internal/storage/postgres/migrate.go
    - config.toml
  modified: []

key-decisions:
  - "Smart env callback maps TICK_DB_MAX_CONNS to db.max_conns by matching known section prefixes"
  - "Defaults applied before validation so zero-value fields get sensible defaults"
  - "Lease pool falls back to general DB URL if LeasePoolURL is empty"
  - "Migration runner uses separate sql.Open connection, not runtime pgxpool"

patterns-established:
  - "Config loading: koanf.New(.) with file.Provider + env.Provider + smart callback"
  - "Dual pool pattern: separate Pools struct with General and Lease pgxpool.Pool"
  - "Migration pattern: goose.NewProvider with DialectPostgres and migrations.FS"
  - "Fail-fast validation: errors.Join to collect all validation failures"

requirements-completed: [FOUNDATION]

# Metrics
duration: 4min
completed: 2026-02-21
---

# Phase 1 Plan 3: Configuration + Storage Infrastructure Summary

**TOML+env config loading via koanf with fail-fast validation, dual pgxpool connection pools (general 25 + lease 5 conns), and goose Provider API migration runner with embedded SQL**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-21T13:02:36Z
- **Completed:** 2026-02-21T13:06:33Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- Configuration loads from TOML file with TICK_ prefixed environment variable overrides using koanf v2
- Smart env callback correctly maps multi-word keys (TICK_DB_MAX_CONNS -> db.max_conns) without naive underscore replacement
- Fail-fast validation reports all errors simultaneously (not just the first)
- Dual connection pools ensure lease heartbeats are never starved by query load
- Migration runner uses goose Provider API (not global state) with pgx stdlib driver

## Task Commits

Each task was committed atomically:

1. **Task 1: Config loading with TOML and env overrides** - `8e7ab24` (feat)
2. **Task 2: Dual connection pools and migration runner** - `7311b37` (feat)

## Files Created/Modified
- `internal/config/config.go` - Config struct hierarchy, Load function, Validate, applyDefaults, envCallback
- `internal/config/config_test.go` - 12 unit tests covering load, override, defaults, validation, edge cases
- `internal/storage/postgres/pool.go` - Pools struct with NewPools creating dual pgxpool.Pool instances
- `internal/storage/postgres/migrate.go` - RunMigrations and RollbackMigrations via goose Provider API
- `config.toml` - Default configuration file with all sections and documented defaults

## Decisions Made
- Used smart env callback that matches known section prefixes (db, lease, log, scheduler) instead of naive underscore-to-dot replacement, solving the koanf env var pitfall documented in RESEARCH.md
- Defaults are applied before validation so users only need to set required values (db.url)
- Lease pool URL falls back to general DB URL if unset, simplifying single-database deployments
- Migration runner opens a separate sql.Open("pgx") connection rather than using runtime pgxpool, as required by goose Provider API

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed partition_count_zero test case**
- **Found during:** Task 1 (config tests)
- **Issue:** Test expected validation error for `partition_count = 0` in TOML, but applyDefaults() correctly sets zero-value to 16 before validation runs
- **Fix:** Changed test to use non-zero invalid value (7) for TOML-based test; added direct Validate() test for zero partition count bypassing defaults
- **Files modified:** internal/config/config_test.go
- **Verification:** All 12 tests pass
- **Committed in:** 8e7ab24 (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 bug in test logic)
**Impact on plan:** Minimal -- test correction ensures accurate coverage of both code paths (via Load and via direct Validate).

## Issues Encountered

Task 2 commit included pre-staged domain files from an interrupted plan 01-02 execution. These files were already in the git staging area and were included in the commit alongside pool.go and migrate.go. The domain files are valid and compile correctly -- they were simply committed under this plan's commit instead of 01-02.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Configuration system ready for all runtime phases to load settings
- Dual connection pools ready for Phase 2 (lease infrastructure) and Phase 4+ (materialization/execution)
- Migration runner ready for programmatic schema management in CI/CD and application startup
- All Phase 1 infrastructure (schema, domain types, config, pools, migrations) is now complete

## Self-Check: PASSED

- All 5 created files exist on disk
- Both task commits found in git log (8e7ab24, 7311b37)
- `go build ./...` passes
- `go test ./internal/config/...` passes (12 tests)
- `go vet ./...` passes

---
*Phase: 01-schema-and-domain-foundation*
*Completed: 2026-02-21*
