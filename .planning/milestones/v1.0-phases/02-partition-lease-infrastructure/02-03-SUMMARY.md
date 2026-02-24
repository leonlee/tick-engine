---
phase: 02-partition-lease-infrastructure
plan: 03
subsystem: cluster, infra
tags: [raft, hashicorp-raft, consistent-hashing, hashring, cluster-membership, partition-assignment]

# Dependency graph
requires:
  - phase: 02-partition-lease-infrastructure
    provides: "ClusterConfig for Raft bind address, data directory, join address, startup delay; AppPartitionCount (256)"
provides:
  - "Raft cluster node with membership FSM (join/leave/snapshot/restore)"
  - "MembershipFSM with onChange callback for downstream partition recalculation"
  - "Consistent hashing ring mapping 256 partitions to cluster nodes"
  - "Ring.UpdateMembers integration point for Raft FSM onChange"
  - "Thread-safe concurrent ring reads and updates"
affects: [02-partition-lease-infrastructure, 05-job-executor]

# Tech tracking
tech-stack:
  added: [hashicorp/raft v1.7.3, hashicorp/raft-boltdb/v2 v2.3.1, serialx/hashring]
  patterns: [in-memory Raft stores for testing, FSM onChange callback for ring recalculation, atomic ring rebuild under write lock]

key-files:
  created:
    - internal/cluster/membership.go
    - internal/cluster/fsm.go
    - internal/cluster/raft.go
    - internal/cluster/raft_test.go
    - internal/partition/ring.go
    - internal/partition/ring_test.go
  modified:
    - go.mod
    - go.sum

key-decisions:
  - "Bootstrap node self-registers in FSM via Join (Raft bootstrap adds to config but not FSM)"
  - "In-memory Raft stores with aggressive timeouts (50ms heartbeat/election, 5ms commit) for fast tests"
  - "Ring rebuilt atomically via hashring.New on membership change (swap under write lock)"
  - "Raft log output discarded in test mode to reduce noise"

patterns-established:
  - "Raft FSM onChange callback: synchronous notification to downstream systems after membership mutation"
  - "In-memory Raft cluster testing: InmemTransport + Connect() for multi-node tests without networking"
  - "Consistent hashing ring: partition-key format 'partition-{id}' for deterministic mapping"

requirements-completed: [EXEC-08]

# Metrics
duration: 6min
completed: 2026-02-21
---

# Phase 2 Plan 3: Raft Cluster Membership and Consistent Hashing Ring Summary

**Embedded Raft consensus tracking cluster membership with onChange callback driving consistent hashing ring for 256-partition-to-node assignment**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-21T14:51:41Z
- **Completed:** 2026-02-21T14:57:36Z
- **Tasks:** 2
- **Files modified:** 8

## Accomplishments
- Implemented Raft cluster node with MembershipFSM tracking cluster members via consensus
- Node lifecycle: create, bootstrap, join, leave, shutdown with in-memory and production modes
- Consistent hashing ring deterministically maps 256 partitions to cluster nodes
- Ring.UpdateMembers is the integration point for Raft FSM onChange callback
- 13 tests passing: 5 cluster tests (bootstrap, 3-node join, leave, onChange, snapshot/restore) + 8 ring tests (distribution, minimal reassignment, thread safety)

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement Raft cluster node with membership FSM** - `c447fff` (feat)
2. **Task 2: Implement consistent hashing ring for partition assignment** - `d5cc979` (feat)

## Files Created/Modified
- `internal/cluster/membership.go` - Member and MembershipChange types, ChangeType enum
- `internal/cluster/fsm.go` - MembershipFSM implementing raft.FSM interface with onChange callback
- `internal/cluster/raft.go` - Node wrapping hashicorp/raft with lifecycle management
- `internal/cluster/raft_test.go` - Multi-node cluster tests using in-memory transport
- `internal/partition/ring.go` - Consistent hashing ring wrapper around serialx/hashring
- `internal/partition/ring_test.go` - Ring distribution, reassignment, and thread-safety tests
- `go.mod` - Added hashicorp/raft, raft-boltdb/v2, serialx/hashring dependencies
- `go.sum` - Updated checksums

## Decisions Made
- Bootstrap node must explicitly self-register in FSM via Join call (Raft bootstrap only adds node to Raft config, not the application-level FSM membership)
- In-memory Raft with 50ms heartbeat/election and 5ms commit for fast test execution
- Ring is rebuilt by creating a new hashring.New() and swapping under write lock (atomic rebuild, not incremental)
- Raft log output suppressed in test mode via io.Discard

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed testSnapshotReader missing io.EOF**
- **Found during:** Task 1 (raft_test.go)
- **Issue:** testSnapshotReader.Read returned (0, nil) instead of (0, io.EOF) when data exhausted, causing io.ReadAll to loop forever
- **Fix:** Return io.EOF when offset >= len(data)
- **Files modified:** internal/cluster/raft_test.go
- **Verification:** TestFSMSnapshotRestore completes instantly
- **Committed in:** c447fff (Task 1 commit)

**2. [Rule 1 - Bug] Fixed 3-node cluster test expecting FSM self-registration**
- **Found during:** Task 1 (raft_test.go)
- **Issue:** Bootstrap node was in Raft config but not in FSM member map (bootstrap adds to Raft configuration, not to FSM). Tests expected 3 FSM members but only saw 2.
- **Fix:** Added explicit node1.Join("node-1", "node-1") to register bootstrap node in FSM before joining other nodes
- **Files modified:** internal/cluster/raft_test.go
- **Verification:** TestThreeNodeCluster and TestNodeLeave both pass
- **Committed in:** c447fff (Task 1 commit)

---

**Total deviations:** 2 auto-fixed (2 bug fixes)
**Impact on plan:** Both were test implementation bugs caught during initial test run. No scope creep.

## Issues Encountered
None beyond the auto-fixed test bugs above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Raft cluster node ready for partition lease manager integration (02-04)
- Ring.UpdateMembers ready to be wired to FSM onChange in the lease manager
- MembershipFSM onChange callback pattern established for downstream systems
- All tests pass including race detector on ring operations

## Self-Check: PASSED

All 7 files verified present. Both task commits (c447fff, d5cc979) verified in git log.

---
*Phase: 02-partition-lease-infrastructure*
*Completed: 2026-02-21*
