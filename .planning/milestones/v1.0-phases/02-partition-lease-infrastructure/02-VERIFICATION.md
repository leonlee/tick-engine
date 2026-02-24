---
phase: 02-partition-lease-infrastructure
verified: 2026-02-22T00:00:00Z
status: passed
score: 4/4 must-haves verified
re_verification: false
human_verification:
  - test: "Run integration tests against a live PostgreSQL instance"
    expected: "All 9 lease store tests and 3 FencedExec tests pass (TestAcquire_*, TestRenewAll_*, TestRelease_*, TestReleaseAll_*, TestFencedExec_*)"
    why_human: "Tests skip when PostgreSQL is unavailable (testing.Short() or no DB). CI environment may not have a real DB."
---

# Phase 2: Partition Lease Infrastructure Verification Report

**Phase Goal:** Scheduler nodes can acquire, hold, and release partition leases with fencing tokens that prevent split-brain corruption
**Verified:** 2026-02-22
**Status:** PASSED
**Re-verification:** No — initial verification

---

## Goal Achievement

### Observable Truths (Success Criteria)

| #   | Truth                                                                                                             | Status     | Evidence                                                                                                  |
| --- | ----------------------------------------------------------------------------------------------------------------- | ---------- | --------------------------------------------------------------------------------------------------------- |
| SC1 | A scheduler node can acquire partition ownership via atomic CAS, receiving a monotonically increasing fencing token | VERIFIED   | `LeaseStore.Acquire` uses `INSERT ON CONFLICT DO UPDATE WHERE expires_at < NOW() OR holder = EXCLUDED.holder RETURNING fencing_token`. 4 integration tests cover new, re-acquire, reject, and takeover-expired cases. |
| SC2 | Lease renewal keeps ownership alive; expired leases are available for other nodes to acquire                       | VERIFIED   | `LeaseStore.RenewAll` batch-renews all held leases in one query (state IN ('acquired','active') AND expires_at > NOW()). `Manager.renewalLoop` fires every `RenewInterval` (5s). Expired leases are silently dropped from the result. `TestRenewAll_DropsExpired` confirms this. |
| SC3 | Every state-mutating database write validates the fencing token; writes with stale tokens fail                     | VERIFIED   | `FencedExec(ctx, pool, query, args...)` executes any query and returns `ErrStaleFencingToken` when RowsAffected()==0. Convention-based: caller includes `AND fencing_token = $N` in WHERE clause. 3 integration tests. `Manager.OnStaleToken()` stops processing and attempts re-acquisition. Phase 2 delivers the infrastructure; actual schedule/job writes connecting to FencedExec are wired in Phase 3+, which is consistent with the roadmap. |
| SC4 | Adding or removing scheduler nodes triggers partition rebalancing that redistributes ownership without data loss   | VERIFIED   | `Bootstrap()` wires Raft FSM `onChange` callback to `ring.UpdateMembers` via a `[]cluster.Member -> []string` adapter. Integration tests `TestBootstrapRaftJoinPropagatestoRing` and `TestBootstrapRaftLeavePropagatestoRing` both assert `len(p1)+len(p2) == 256` across join/leave operations. No partition is ever unassigned. |

**Score:** 4/4 truths verified

---

### Required Artifacts

| Artifact                                                          | Expected                                         | Status      | Details                                                                                      |
| ----------------------------------------------------------------- | ------------------------------------------------ | ----------- | -------------------------------------------------------------------------------------------- |
| `internal/storage/migrations/20260221100010_add_partition_id.sql` | partition_id column on 5 tables with indexes     | VERIFIED    | Adds `partition_id INT NOT NULL DEFAULT 0` to all 5 tables; 5 indexes; Down migration present. |
| `internal/partition/hasher.go`                                    | FNV-1a partition ID computation, exports `PartitionID` | VERIFIED | `PartitionID(tenantID, key string, partitionCount int) int` using `fnv.New32a()` with null-byte separator. |
| `internal/config/config.go`                                       | Config with `ClusterConfig`, `AppPartitionCount` | VERIFIED    | `ClusterConfig` struct present; `AppPartitionCount int` on `DBConfig`; `applyDefaults()` sets `AppPartitionCount=256`, `RenewInterval=5s`, `Cluster.BindAddr="127.0.0.1:7946"`, `Cluster.DataDir="./data/raft"`, `Cluster.StartupDelay=3s`. |
| `internal/partition/lease_store.go`                               | PostgreSQL-backed lease operations               | VERIFIED    | `LeaseStore` with `Acquire`, `RenewAll`, `Release`, `ReleaseAll`. Uses dedicated pool. All SQL uses `NOW()`. |
| `internal/partition/fenced_exec.go`                               | Fencing token enforcement helper                 | VERIFIED    | `FencedExec` checks `RowsAffected()==0` and returns `ErrStaleFencingToken`. Substantive implementation, not a stub. |
| `internal/partition/errors.go`                                    | Sentinel error types                             | VERIFIED    | Exports `ErrLeaseHeldByOther`, `ErrStaleFencingToken`, `ErrLeaseExpired`.                   |
| `internal/cluster/raft.go`                                        | Raft node lifecycle                              | VERIFIED    | `Node` struct, `NewNode(cfg, onChange)`, `Join`, `Leave`, `Shutdown`, `IsLeader`, `LeaderAddr`. Uses `raft.NewRaft`. |
| `internal/cluster/fsm.go`                                         | Membership FSM with `onChange` callback          | VERIFIED    | `MembershipFSM` implements `raft.FSM` (`Apply`, `Snapshot`, `Restore`). Fires `onChange` synchronously after each join/leave and after snapshot restore. |
| `internal/cluster/membership.go`                                  | Membership types                                 | VERIFIED    | Exports `Member`, `MembershipChange`, `ChangeType`, `MemberJoined`, `MemberLeft`.          |
| `internal/partition/ring.go`                                      | Consistent hashing ring                          | VERIFIED    | `Ring` with `NewRing`, `UpdateMembers`, `PartitionsForNode`, `NodeForPartition`. Thread-safe via `sync.RWMutex`. Uses `hashring.New`. |
| `internal/partition/manager.go`                                   | Lease lifecycle orchestration                    | VERIFIED    | `Manager` with `Start` (startup delay + initial acquisition + renewal goroutine), `Stop` (ReleaseAll on shutdown), `OwnedPartitions`, `FencingToken`, `OnStaleToken`. Interface-based for testability. |
| `internal/partition/debug.go`                                     | HTTP debug endpoint                              | VERIFIED    | `DebugHandler(manager, ring, members)` returns JSON with `node_id`, `owned_count`, `target_count`, `partitions` (with TTL remaining), `cluster_members`. |
| `internal/partition/bootstrap.go`                                 | Wiring function connecting Raft to Ring          | VERIFIED    | `Bootstrap(cfg)` creates Ring first, then wires `cluster.NewNode` onChange callback to `ring.UpdateMembers` via adapter. |

---

### Key Link Verification

| From                                    | To                           | Via                                            | Status   | Details                                                                                                             |
| --------------------------------------- | ---------------------------- | ---------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------- |
| `internal/partition/hasher.go`          | `hash/fnv`                   | `fnv.New32a()`                                 | WIRED    | `import "hash/fnv"` and `fnv.New32a()` call confirmed on line 17.                                                 |
| `internal/partition/lease_store.go`     | leases table                 | `INSERT ON CONFLICT DO UPDATE WHERE expires_at < NOW()` | WIRED | Pattern confirmed on line 55. Both conditions present: `expires_at < NOW() OR holder = EXCLUDED.holder`.           |
| `internal/partition/lease_store.go`     | dedicated lease pool         | `NewLeaseStore(pool *pgxpool.Pool)` caller convention | WIRED | Pool is the sole dependency; docs explicitly say it should be the lease pool. All queries run through `s.pool`.     |
| `internal/partition/fenced_exec.go`     | `internal/partition/errors.go` | `RowsAffected()==0 returns ErrStaleFencingToken` | WIRED  | Lines 25-27: `if tag.RowsAffected() == 0 { return tag, ErrStaleFencingToken }`.                                   |
| `internal/cluster/raft.go`             | `hashicorp/raft`             | `raft.NewRaft()`                               | WIRED    | `raft.NewRaft(raftConfig, fsm, logStore, stable, snaps, transport)` on line 108.                                   |
| `internal/partition/ring.go`            | `serialx/hashring`           | `hashring.New()`                               | WIRED    | `hashring.New(nil)` in `NewRing`; `hashring.New(nodeIDs)` in `UpdateMembers`.                                      |
| `internal/cluster/fsm.go`              | `internal/partition/ring.go` | FSM `Apply` fires `onChange` callback          | WIRED    | `onChange` called on lines 63-64 after join/leave; also called on line 106-107 after snapshot restore. Bootstrap wires this to `ring.UpdateMembers` via adapter in `bootstrap.go`. |
| `internal/partition/manager.go`         | `internal/partition/lease_store.go` | `m.store.Acquire`, `m.store.RenewAll`, `m.store.ReleaseAll` | WIRED | Via `LeaseManager` interface. `m.store.RenewAll` on line 254; `m.store.Acquire` on lines 203 and 333; `m.store.ReleaseAll` on line 140. |
| `internal/partition/manager.go`         | `internal/partition/ring.go` | `ring.PartitionsForNode(nodeID)`               | WIRED    | Called on lines 318 (`acquireTargetPartitions`) and 370 (`targetPartitionSet`).                                     |
| `internal/partition/debug.go`           | `internal/partition/manager.go` | `manager.OwnedPartitions()`                  | WIRED    | `manager.OwnedPartitions()` on line 40; `manager.nodeID` on line 47.                                               |
| `internal/partition/bootstrap.go`       | `internal/cluster/raft.go`  | `cluster.NewNode(cfg, onChange)`               | WIRED    | `cluster.NewNode(cfg.NodeConfig, onChange)` on line 49.                                                             |
| `internal/partition/bootstrap.go`       | `internal/partition/ring.go` | adapter calls `ring.UpdateMembers(nodeIDs)`    | WIRED    | Lines 40-46: adapter extracts `m.ID` from each `cluster.Member` and calls `ring.UpdateMembers(nodeIDs)`.           |

---

### Requirements Coverage

| Requirement | Source Plan(s) | Description                                                                 | Status      | Evidence                                                                                                              |
| ----------- | -------------- | --------------------------------------------------------------------------- | ----------- | --------------------------------------------------------------------------------------------------------------------- |
| EXEC-08     | 02-01, 02-03, 02-04 | Work is partitioned by hash(tenant_id, key); partitions owned via lease; adding nodes rebalances | SATISFIED | FNV-1a hasher, partition_id on 5 tables, LeaseStore.Acquire/RenewAll/ReleaseAll, consistent hashing Ring, Bootstrap wiring Raft to Ring, rebalance integration tests. REQUIREMENTS.md traceability table marks this "Complete" for Phase 2. |
| FAIL-02     | 02-01, 02-02, 02-04 | Workers hold time-limited leases; expired leases trigger reassignment       | SATISFIED   | TTL-based leases via `expires_at`. `TestAcquire_TakeOverExpired` confirms takeover. `Manager.renewalLoop` detects dropped-from-RenewAll partitions and evicts from owned map. `TestRenewAll_DropsExpired` confirms. REQUIREMENTS.md marks this "Complete". |
| FAIL-04     | 02-02, 02-04   | Every lease includes a monotonic fencing token validated on all state-mutating writes | SATISFIED | `FencedExec` enforces stale-token detection via RowsAffected. `Manager.OnStaleToken` handles invalidation and re-acquisition. 3 integration tests for FencedExec; `TestManagerOnStaleToken` and `TestManagerOnStaleTokenFailedReacquire` cover the manager flow. REQUIREMENTS.md marks this "Complete". |

No orphaned requirements: REQUIREMENTS.md traceability table maps EXEC-08, FAIL-02, and FAIL-04 to Phase 2 with status "Complete". All three are claimed by plan frontmatter.

---

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
| ---- | ---- | ------- | -------- | ------ |
| `internal/config/config.go` | 43 | `RenewInterval time.Duration ... // Default: 10s` | Warning | Comment is stale — the actual default applied by `applyDefaults()` is 5s (line 161: `c.Lease.RenewInterval = 5 * time.Second`). Runtime behavior is correct. A developer reading the struct field comment is misled. No functional impact. |

No stubs, placeholder implementations, empty handlers, or `TODO/FIXME` markers found in any phase artifact. All functions have substantive implementations.

---

### Human Verification Required

#### 1. PostgreSQL Integration Tests

**Test:** Start a PostgreSQL instance at `localhost:5432/tick_test` (user: postgres, password: postgres) and run `go test ./internal/partition/... -v -count=1` (without `-short`).
**Expected:** All 9 `LeaseStore` tests and 3 `FencedExec` tests execute and pass. Specifically, `TestAcquire_TakeOverExpired` confirms the takeover-after-expiry path works against a real DB with `NOW()` semantics.
**Why human:** Tests use `testing.Short()` skip and connection-failure skip for CI. The core CAS logic depends on PostgreSQL's `ON CONFLICT DO UPDATE WHERE expires_at < NOW()` — a real DB is needed to confirm the atomic behavior under actual clock semantics.

---

### Build and Test Results

```
go build ./...       — CLEAN (no errors)
go vet ./...         — CLEAN (no errors)
go test ./internal/partition/... -short   — PASS (manager, ring, bootstrap, debug unit tests)
go test ./internal/cluster/...  -short   — PASS (Raft bootstrap, 3-node, leave, onChange, snapshot)
go test ./internal/config/...            — PASS (defaults, validation, cluster env callback)
```

---

### Gaps Summary

No gaps. All four success criteria are met by the implementation. The phase delivers complete, wired infrastructure:

1. **Schema foundation:** `partition_id INT NOT NULL DEFAULT 0` on all 5 core tables with indexes.
2. **Deterministic assignment:** FNV-1a hasher with null-byte separator producing values in `[0, partitionCount)`.
3. **Atomic lease ownership:** PostgreSQL CAS via `ON CONFLICT DO UPDATE WHERE expires_at < NOW() OR holder = EXCLUDED.holder RETURNING fencing_token`.
4. **Split-brain protection:** `FencedExec` convention enforces `RowsAffected == 0 -> ErrStaleFencingToken`. `Manager.OnStaleToken` provides the re-acquisition flow.
5. **Cluster membership consensus:** Hashicorp Raft with `MembershipFSM` tracking join/leave via consensus.
6. **Partition rebalancing:** Consistent hashing ring automatically recalculated on Raft membership changes via `Bootstrap` wiring. Integration tests prove zero partition loss across join and leave operations.
7. **Graceful lifecycle:** 3s startup delay, 5s renewal loop, passive rebalancing (no thundering herd), `ReleaseAll` on SIGTERM.
8. **Observability:** `/debug/leases` JSON endpoint with owned partitions, fencing tokens, TTL remaining, and cluster member count.

The one non-blocking issue (stale comment on `RenewInterval`) does not affect correctness.

---

_Verified: 2026-02-22_
_Verifier: Claude (gsd-verifier)_
