---
phase: 02-partition-lease-infrastructure
plan: 04
subsystem: infra, cluster
tags: [lease-manager, renewal-loop, rebalancing, graceful-shutdown, fencing-token, debug-endpoint, bootstrap, raft-ring-wiring]

# Dependency graph
requires:
  - phase: 02-partition-lease-infrastructure
    plan: 02
    provides: "LeaseStore with Acquire, RenewAll, Release, ReleaseAll; FencedExec; sentinel errors"
  - phase: 02-partition-lease-infrastructure
    plan: 03
    provides: "Raft cluster Node with MembershipFSM onChange callback; consistent hashing Ring with UpdateMembers"
provides:
  - "Manager: lease lifecycle orchestration (startup delay, acquisition, periodic renewal, passive rebalancing, graceful shutdown)"
  - "OwnedPartitions() and FencingToken(partitionID) for downstream consumption"
  - "OnStaleToken(partitionID) for fencing token invalidation and re-acquisition"
  - "DebugHandler: /debug/leases HTTP endpoint returning JSON with owned partitions, TTL remaining, fencing tokens"
  - "Bootstrap: wires Raft FSM onChange callback to Ring.UpdateMembers via Member-to-string adapter"
  - "Interfaces: LeaseManager, PartitionRing, MemberCounter for testable dependency injection"
affects: [03-api-and-ingestion, 04-occurrence-materialization, 05-job-executor]

# Tech tracking
tech-stack:
  added: [log/slog structured logging, net/http/httptest]
  patterns: [interface-based dependency injection for unit testing without DB, passive rebalancing via ring-check-then-stop-renewing, Bootstrap wiring pattern connecting Raft onChange to Ring]

key-files:
  created:
    - internal/partition/manager.go
    - internal/partition/manager_test.go
    - internal/partition/debug.go
    - internal/partition/debug_test.go
    - internal/partition/bootstrap.go
    - internal/partition/bootstrap_test.go
  modified: []

key-decisions:
  - "Interface-based testing: LeaseManager, PartitionRing, MemberCounter interfaces enable fast unit tests without PostgreSQL or Raft"
  - "Passive rebalancing: manager stops tracking non-target partitions (no Release call) per CONTEXT.md, allowing natural TTL expiry"
  - "ownedLease struct stores both FencingToken and ExpiresAt for debug endpoint TTL display"
  - "Bootstrap creates Ring before Node so ring exists when first onChange fires during Raft bootstrap"

patterns-established:
  - "Manager lifecycle: Start(ctx) with startup delay, renewal goroutine, Stop(ctx) with ReleaseAll"
  - "Passive rebalance: check ring.PartitionsForNode in renewal loop, drop non-target from owned map without Release"
  - "OnStaleToken flow: delete from owned, attempt re-acquire, restore on success"
  - "Bootstrap wiring: adapter function extracts Member.ID to bridge []cluster.Member -> []string for ring.UpdateMembers"

requirements-completed: [EXEC-08, FAIL-02, FAIL-04]

# Metrics
duration: 5min
completed: 2026-02-21
---

# Phase 2 Plan 4: Lease Manager, Debug Endpoint, and Bootstrap Wiring Summary

**Lease lifecycle manager with 3s startup delay, 5s renewal loop, passive rebalancing, graceful shutdown, /debug/leases JSON endpoint, and Bootstrap wiring Raft membership changes to consistent hashing ring**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-21T15:02:08Z
- **Completed:** 2026-02-21T15:07:25Z
- **Tasks:** 3
- **Files modified:** 6

## Accomplishments
- Implemented lease lifecycle Manager that orchestrates startup delay (3s), partition acquisition, periodic renewal (5s), passive rebalancing (no Release on rebalance per CONTEXT.md), stale token re-acquisition, and graceful shutdown (ReleaseAll on SIGTERM)
- Created /debug/leases HTTP endpoint returning JSON with node ID, owned/target partition counts, per-partition fencing tokens and TTL remaining
- Wired Raft FSM onChange callback to Ring.UpdateMembers via Bootstrap function with Member-to-string adapter, closing the critical integration gap between cluster membership and consistent hashing
- 18 new tests: 10 manager unit tests, 3 debug handler tests, 5 bootstrap integration tests (including full Raft join/leave -> ring recalculation chain)

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement lease lifecycle manager** - `631ddd5` (feat)
2. **Task 2: Implement /debug/leases HTTP handler** - `51d75c2` (feat)
3. **Task 3: Wire Raft membership changes to consistent hashing ring** - `5d14689` (feat)

## Files Created/Modified
- `internal/partition/manager.go` - Lease lifecycle orchestration: Manager struct, Start/Stop, renewal loop, passive rebalance, OnStaleToken, FencingToken lookup
- `internal/partition/manager_test.go` - 10 unit tests with mock LeaseStore and Ring: startup delay, acquisition, renewal, rebalance, shutdown, stale token
- `internal/partition/debug.go` - DebugHandler returning JSON with owned partitions, fencing tokens, TTL remaining, cluster member count
- `internal/partition/debug_test.go` - 3 tests: JSON structure, target-not-acquired partitions, nil member counter safety
- `internal/partition/bootstrap.go` - Bootstrap function wiring cluster.NewNode onChange to ring.UpdateMembers via adapter
- `internal/partition/bootstrap_test.go` - 5 integration tests: single-node, join propagation, leave propagation, invalid config, invalid partition count

## Decisions Made
- Interface-based dependency injection (LeaseManager, PartitionRing, MemberCounter) enables fast unit tests without PostgreSQL or running Raft. The concrete LeaseStore and Ring satisfy these interfaces naturally.
- Passive rebalancing per CONTEXT.md: on renewal cycle, partitions no longer in ring target list are removed from the owned map but NOT explicitly released. They expire naturally via TTL, avoiding thundering herd (Pitfall 3 from RESEARCH.md).
- The ownedLease struct stores both FencingToken and ExpiresAt, enabling the debug endpoint to show accurate TTL remaining.
- Bootstrap creates Ring before Node to ensure the ring exists when the first FSM onChange callback fires during Raft bootstrap.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required. All tests use mocks or in-memory Raft.

## Next Phase Readiness
- Manager ready for application wiring: Start/Stop lifecycle, FencingToken(partitionID) for FencedExec calls
- Debug endpoint ready to register on HTTP mux: `mux.HandleFunc("/debug/leases", partition.DebugHandler(mgr, ring, memberCounter))`
- Bootstrap ready for main.go integration: single call creates and wires Node + Ring
- Phase 2 complete: all four plans delivered (schema/hasher, lease store, Raft/ring, manager/bootstrap)
- Ready for Phase 3 (API and Ingestion): partition-aware schedule creation with FNV-1a hashing and fenced writes

## Self-Check: PASSED

All 6 files verified present. All 3 task commits (631ddd5, 51d75c2, 5d14689) verified in git log.

---
*Phase: 02-partition-lease-infrastructure*
*Completed: 2026-02-21*
