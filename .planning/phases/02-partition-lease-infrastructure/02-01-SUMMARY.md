---
phase: 02-partition-lease-infrastructure
plan: 01
subsystem: database, infra
tags: [postgres, fnv, partition, config, migration, koanf, raft]

# Dependency graph
requires:
  - phase: 01-schema-and-domain-foundation
    provides: "Core tables (schedule_definitions, schedule_states, occurrences, jobs, runs), config infrastructure, migration runner"
provides:
  - "partition_id column on 5 core tables with indexes for partition-scoped queries"
  - "FNV-1a PartitionID(tenantID, key, partitionCount) function"
  - "ClusterConfig struct for Raft bind address, data directory, join address, startup delay"
  - "AppPartitionCount config (256) separate from DB PartitionCount (16)"
  - "RenewInterval default corrected to 5s per CONTEXT.md"
affects: [02-partition-lease-infrastructure, 03-api-and-ingestion, 04-occurrence-materialization, 05-job-executor]

# Tech tracking
tech-stack:
  added: [hash/fnv (stdlib)]
  patterns: [dual-layer partitioning (16 DB hash + 256 app-level), null-byte separator in FNV-1a hash, config section for cluster coordination]

key-files:
  created:
    - internal/storage/migrations/20260221100010_add_partition_id.sql
    - internal/partition/hasher.go
    - internal/partition/hasher_test.go
  modified:
    - internal/config/config.go
    - internal/config/config_test.go
    - config.toml

key-decisions:
  - "Keep 16 DB hash partitions and 256 app partitions as independent layers"
  - "RenewInterval default changed from 10s to 5s per CONTEXT.md locked decision"
  - "ClusterConfig with 3s startup delay (within 2-5s range per CONTEXT.md)"
  - "AppPartitionCount on DBConfig (not separate struct) for simplicity"

patterns-established:
  - "Dual-layer partitioning: 16 PostgreSQL PARTITION BY HASH for query perf, 256 application-level partition_id for lease ownership"
  - "FNV-1a with null-byte separator for deterministic partition assignment from (tenant_id, key)"
  - "Cluster config section with env override via TICK_CLUSTER_* prefix"

requirements-completed: [EXEC-08, FAIL-02]

# Metrics
duration: 3min
completed: 2026-02-21
---

# Phase 2 Plan 1: Partition Schema and Config Foundation Summary

**FNV-1a partition hasher, partition_id column on 5 core tables, and cluster/lease config defaults aligned to CONTEXT.md locked decisions**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-21T14:45:36Z
- **Completed:** 2026-02-21T14:48:59Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- Added `partition_id INT NOT NULL DEFAULT 0` to schedule_definitions, schedule_states, occurrences, jobs, and runs with indexes for partition-scoped queries
- Implemented deterministic FNV-1a partition hasher with null-byte separator to prevent (tenant, key) boundary collisions
- Added ClusterConfig struct for Raft coordination (bind_addr, data_dir, join_addr, startup_delay)
- Corrected RenewInterval default from 10s to 5s per CONTEXT.md locked decision
- Added AppPartitionCount (256) as distinct from DB PartitionCount (16) -- two independent partition layers

## Task Commits

Each task was committed atomically:

1. **Task 1: Add partition_id column migration and update config defaults** - `0719e84` (feat)
2. **Task 2: Implement FNV-1a partition hasher with tests** - `68d3f11` (feat)

## Files Created/Modified
- `internal/storage/migrations/20260221100010_add_partition_id.sql` - Goose migration adding partition_id column and indexes to 5 core tables
- `internal/partition/hasher.go` - FNV-1a partition ID computation from (tenant_id, key)
- `internal/partition/hasher_test.go` - Tests for determinism, range, distribution, separator, empty inputs
- `internal/config/config.go` - Added ClusterConfig, AppPartitionCount, updated RenewInterval default to 5s
- `internal/config/config_test.go` - Tests for new defaults, validation, and cluster env callback
- `config.toml` - Added cluster section, app_partition_count, updated renew_interval to 5s

## Decisions Made
- Kept 16 DB hash partitions and 256 app-level partitions as independent layers (DB partitions for PostgreSQL query performance, app partitions for lease ownership)
- Changed RenewInterval default from 10s to 5s to match CONTEXT.md locked decision (1/6 of 30s TTL)
- Chose 3s startup delay (within the 2-5s range allowed by CONTEXT.md)
- Placed AppPartitionCount on DBConfig rather than creating a separate PartitionConfig struct

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- partition_id column ready for lease store (02-02) to assign partitions to nodes
- PartitionID function ready for API/ingestion layer (Phase 3) to compute partition at schedule creation
- ClusterConfig ready for Raft cluster setup (02-03)
- All existing tests pass with updated defaults (no regressions)

## Self-Check: PASSED

All 6 files verified present. Both task commits (0719e84, 68d3f11) verified in git log.

---
*Phase: 02-partition-lease-infrastructure*
*Completed: 2026-02-21*
