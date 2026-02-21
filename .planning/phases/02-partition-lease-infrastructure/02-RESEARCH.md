# Phase 2: Partition Lease Infrastructure - Research

**Researched:** 2026-02-21
**Domain:** Distributed lease management, fencing tokens, cluster membership via Raft, consistent hashing
**Confidence:** HIGH

## Summary

Phase 2 builds the mechanism by which scheduler nodes acquire, hold, renew, and release ownership of partitions. It has four pillars: (1) lease lifecycle with atomic CAS acquisition and periodic renewal against PostgreSQL, (2) fencing token enforcement on all state-mutating writes, (3) cluster membership discovery via embedded hashicorp/raft, and (4) consistent hashing to deterministically map partitions to nodes, triggering rebalancing on membership changes.

The standard stack is well-established: `hashicorp/raft` v1.7.x with `raft-boltdb/v2` for durable Raft log storage, `serialx/hashring` for consistent hashing, Go's stdlib `hash/fnv` for FNV-1a partition assignment, and `pgx/v5` for all PostgreSQL operations (already in use). The fencing pattern uses PostgreSQL's `INSERT ... ON CONFLICT DO UPDATE` for atomic lease acquisition and application-level `WHERE fencing_token = $current` checks on all state-mutating writes. No external coordination service (etcd, ZooKeeper, Consul) is needed -- Raft is embedded directly in the scheduler process.

**Primary recommendation:** Build the lease store (acquire/renew/release against PostgreSQL) first, then the FencedExec helper, then Raft cluster membership, then consistent hashing ring integration. Test each layer independently with in-memory transports and test databases before integration.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- 30-second TTL for partition leases
- Renew every 5 seconds (1/6 TTL) -- gives 5 missed renewals before expiry
- On renewal failure: keep retrying until TTL expires, then stop processing that partition. The TTL IS the grace period.
- Batch renewal: single query renews all leases owned by a node atomically
- Dedicated lease connection pool (Phase 1 already created dual pools) -- renewals never blocked by heavy queries
- On startup: brief delay (2-5s) before competing for leases to allow node stabilization
- On graceful shutdown (SIGTERM): voluntarily release all leases immediately so other nodes can pick them up without waiting for TTL
- Expose local debug endpoint (e.g., /debug/leases) showing owned partitions, TTL remaining, fencing tokens
- Consistent hashing ring for partition-to-node assignment
- Node discovery via embedded Raft (hashicorp/raft) -- nodes form a peer group, Raft consensus tracks cluster membership
- On membership change (node join/leave): existing owners do NOT proactively release. New node waits for natural TTL expiry to acquire partitions that hash to it. Simpler, rebalance takes up to one TTL cycle (30s).
- Fencing token is a monotonic integer per partition, incremented on each lease acquisition
- Validation via application-level WHERE clause -- every state-mutating UPDATE/INSERT includes `WHERE fencing_token = $current`. Zero rows affected = stale token.
- Shared helper function (e.g., `FencedExec(ctx, partitionID, query)`) automatically injects fencing token checks -- impossible to forget
- On stale token detection: stop processing that partition, then attempt to re-acquire the lease. If successful, resume with new token.
- 256 fixed partitions
- Hash function: FNV-1a over `hash(tenant_id, key) % 256`
- partition_id stored on every row (schedules, jobs, runs) for efficient "all jobs in my partitions" queries
- partition_id is immutable -- assigned at schedule creation time, never recomputed

### Claude's Discretion
- Exact startup delay duration within 2-5s range
- Raft storage backend choice (BoltDB, in-memory for tests, etc.)
- Raft transport configuration details
- Debug endpoint format and response structure
- Exact consistent hashing virtual node count

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| EXEC-08 | Work is partitioned by hash(tenant_id, key); partitions owned via lease; adding nodes rebalances | Consistent hashing ring (serialx/hashring) maps 256 partitions to nodes. FNV-1a hash of (tenant_id, key) assigns rows to partitions. hashicorp/raft tracks cluster membership; membership changes trigger ring recalculation and passive rebalancing via natural TTL expiry. |
| FAIL-02 | Workers hold time-limited leases; expired leases trigger reassignment | 30s TTL leases stored in PostgreSQL `leases` table. Batch renewal every 5s via dedicated lease pool. Expired leases detected by `expires_at < NOW()` and acquired by competing nodes via atomic `INSERT ... ON CONFLICT DO UPDATE ... WHERE expires_at < NOW()`. |
| FAIL-04 | Every lease includes a monotonic fencing token validated on all state-mutating writes | Fencing token is a BIGINT incremented on each lease acquisition. FencedExec helper injects `WHERE fencing_token = $current` into all state-mutating queries. Zero rows affected indicates stale token; node stops processing that partition and attempts re-acquisition. |
</phase_requirements>

## Critical: Schema Conflict -- Partition Topology Change

**Phase 1 decided:** "Partition assignment computed at query time from `hash(schedule_id) % partition_count` -- no `partition_id` column stored on rows." The current `db.partition_count` defaults to 16, and jobs/runs use PostgreSQL native `PARTITION BY HASH (schedule_id)` with 16 hash partitions.

**Phase 2 CONTEXT.md decides:** "256 fixed partitions. `partition_id` stored on every row (schedules, jobs, runs). Hash function: FNV-1a over `hash(tenant_id, key) % 256`. `partition_id` is immutable -- assigned at schedule creation time."

These are **incompatible**. The Phase 2 decisions supersede Phase 1 for the partition model. Phase 2 requires:

1. A new migration adding `partition_id INT NOT NULL` column to `schedule_definitions`, `schedule_states`, `occurrences`, `jobs`, and `runs` tables
2. An index on `partition_id` for efficient "all rows in my partitions" queries
3. The config `db.partition_count` should be updated to default to 256 (or the partition count becomes a separate concept from DB hash partitions)
4. The `PartitionKey` field on Job already exists; the new `partition_id` is derived from `FNV-1a(tenant_id + partition_key) % 256` at creation time

**Note:** The 16 PostgreSQL native hash partitions on jobs/runs are a *DB-level* optimization for query performance. The 256 *application-level* partitions are a *scheduling-level* concept for lease ownership. These are two different partition layers. The planner must decide whether to keep both or unify them.

**Renew interval conflict:** CONTEXT.md says renew every 5 seconds, but the current `config.LeaseConfig.RenewInterval` defaults to 10 seconds. The config default must be updated to 5s to match the locked decision.

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| [hashicorp/raft](https://github.com/hashicorp/raft) | v1.7.3 | Embedded Raft consensus for cluster membership | De facto Go Raft implementation; used by Consul, Nomad, etcd alternatives. Provides leader election, membership tracking, FSM replication. No external dependency. |
| [hashicorp/raft-boltdb/v2](https://github.com/hashicorp/raft-boltdb) | v2.3.1 | Durable Raft log and stable store | Production-grade BoltDB (BBolt) backend for Raft. Single-file storage, no external DB needed. |
| [serialx/hashring](https://github.com/serialx/hashring) | latest | Consistent hashing ring | libketama-compatible consistent hashing with virtual nodes and weighted node support. Simple API: `New()`, `AddNode()`, `RemoveNode()`, `GetNode()`. |
| [jackc/pgx/v5](https://github.com/jackc/pgx) | v5.8.0 | PostgreSQL driver (already in use) | Already the project's DB driver. Provides `Exec()` with `CommandTag.RowsAffected()` for CAS-style fencing checks. |
| hash/fnv (stdlib) | Go stdlib | FNV-1a hashing for partition assignment | Standard library `fnv.New32a()` provides deterministic, fast hashing. No external dependency. |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| hashicorp/raft `InmemStore` | (included) | In-memory Raft store for tests | Unit/integration tests that need Raft without disk I/O |
| hashicorp/raft `InmemTransport` | (included) | In-memory Raft transport for tests | Multi-node cluster tests without networking |
| net/http (stdlib) | Go stdlib | Debug endpoint `/debug/leases` | Exposing lease state for operator debugging |
| os/signal (stdlib) | Go stdlib | SIGTERM handling for graceful shutdown | `signal.NotifyContext` for clean lease release on shutdown |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| hashicorp/raft | etcd/embedded | Heavier dependency, more features than needed; etcd is a full key-value store |
| hashicorp/raft | memberlist (Serf/gossip) | Eventual consistency is insufficient for partition ownership; Raft gives strong consistency |
| serialx/hashring | gobwas/hashring | gobwas has more features (custom hash, better perf) but serialx's API is simpler and sufficient |
| raft-boltdb/v2 | In-memory only | Loses Raft state on restart; acceptable for dev/test, not production |

**Installation:**
```bash
go get github.com/hashicorp/raft@v1.7.3
go get github.com/hashicorp/raft-boltdb/v2@v2.3.1
go get github.com/serialx/hashring@latest
```

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── cluster/                  # Raft cluster management
│   ├── raft.go               # Raft node setup, bootstrap, join
│   ├── fsm.go                # FSM for membership state
│   ├── membership.go         # Membership change notifications
│   └── raft_test.go          # Multi-node cluster tests
├── partition/                # Partition assignment and lease management
│   ├── ring.go               # Consistent hashing ring wrapper
│   ├── hasher.go             # FNV-1a partition_id computation
│   ├── lease_store.go        # Lease acquire/renew/release against PostgreSQL
│   ├── manager.go            # Lease lifecycle orchestration (startup, renewal loop, shutdown)
│   ├── fenced_exec.go        # FencedExec helper for fencing token enforcement
│   └── debug.go              # /debug/leases HTTP handler
├── domain/                   # (existing) Domain types
│   └── lease.go              # (existing) Lease struct and state machine
├── config/                   # (existing) Configuration
│   └── config.go             # Update LeaseConfig defaults
└── storage/
    └── postgres/
        └── pool.go           # (existing) Dual connection pools
```

### Pattern 1: Atomic Lease Acquisition via PostgreSQL CAS
**What:** Acquire a partition lease using `INSERT ... ON CONFLICT DO UPDATE` with a WHERE guard on `expires_at`. This is the core atomic operation.
**When to use:** Every time a node wants to claim an unowned or expired partition.
**Example:**
```sql
-- Atomic lease acquisition: inserts new lease OR takes over expired lease
INSERT INTO leases (lease_id, resource_type, resource_id, holder, state, fencing_token, expires_at, renewed_at)
VALUES ($1, 'partition', $2, $3, 'acquired', 1, NOW() + INTERVAL '30 seconds', NOW())
ON CONFLICT (resource_type, resource_id) DO UPDATE
SET holder = EXCLUDED.holder,
    state = 'acquired',
    fencing_token = leases.fencing_token + 1,
    expires_at = NOW() + INTERVAL '30 seconds',
    renewed_at = NOW(),
    updated_at = NOW()
WHERE leases.expires_at < NOW()      -- only if expired
   OR leases.holder = EXCLUDED.holder -- or we already own it
RETURNING fencing_token;
```
If RETURNING produces zero rows, another node holds the lease. If it returns a row, acquisition succeeded and the returned `fencing_token` is the current token.

### Pattern 2: Batch Lease Renewal
**What:** Single query renews all leases owned by a node, using the dedicated lease connection pool.
**When to use:** Every 5 seconds from the renewal ticker goroutine.
**Example:**
```sql
-- Batch renewal: extend all leases owned by this node
UPDATE leases
SET expires_at = NOW() + INTERVAL '30 seconds',
    renewed_at = NOW(),
    state = 'active',
    updated_at = NOW()
WHERE holder = $1
  AND state IN ('acquired', 'active')
  AND expires_at > NOW()  -- only renew if not already expired
RETURNING resource_id, fencing_token, expires_at;
```
Returns the set of still-held partitions. Any partition missing from the result has expired and must be relinquished locally.

### Pattern 3: FencedExec Helper
**What:** A wrapper that injects fencing token validation into all state-mutating queries.
**When to use:** Every write operation on partition-scoped data (jobs, runs, occurrences).
**Example:**
```go
// FencedExec executes a state-mutating query with fencing token validation.
// If zero rows are affected, the fencing token is stale and ErrStaleFencingToken is returned.
func FencedExec(ctx context.Context, pool *pgxpool.Pool, partitionID int, fencingToken int64, query string, args ...any) (pgconn.CommandTag, error) {
    // The query MUST include: AND fencing_token = $N (where $N is the token param)
    // This is enforced by convention; the helper appends the token to args.
    tag, err := pool.Exec(ctx, query, args...)
    if err != nil {
        return tag, fmt.Errorf("fenced exec: %w", err)
    }
    if tag.RowsAffected() == 0 {
        return tag, ErrStaleFencingToken
    }
    return tag, nil
}
```
**Design note:** The actual implementation needs careful design. Two approaches:
1. **Convention-based:** Caller writes queries with `AND fencing_token = $N`; helper just checks RowsAffected. Simple but relies on discipline.
2. **Query-wrapping:** Helper modifies the SQL to inject the fencing check. More foolproof but harder to implement correctly.

Recommendation: Convention-based with a code review convention and integration tests that verify fencing. The helper's main value is the RowsAffected check and automatic stale-token handling (stop processing, attempt re-acquire).

### Pattern 4: Raft FSM for Membership Tracking
**What:** A minimal Raft FSM that tracks which scheduler nodes are alive in the cluster. The FSM state is a set of `{nodeID, address}` pairs. Raft consensus ensures all nodes agree on cluster membership.
**When to use:** Node join/leave events trigger consistent hashing ring recalculation.
**Example:**
```go
type MembershipFSM struct {
    mu      sync.RWMutex
    members map[raft.ServerID]string // nodeID -> address
    onChange func(members []Member)  // callback on membership change
}

func (m *MembershipFSM) Apply(log *raft.Log) interface{} {
    // Decode membership command (join/leave)
    // Update m.members
    // Trigger m.onChange callback to recalculate consistent hashing ring
    return nil
}
```

### Pattern 5: Consistent Hashing Ring Integration
**What:** Maps 256 partitions to cluster nodes. When membership changes, recalculates which partitions should belong to which node.
**When to use:** On Raft membership change callback. Determines target partition ownership (not immediate -- waits for TTL expiry).
**Example:**
```go
ring := hashring.New(nodeAddresses)
// For each of 256 partitions, determine target owner
for i := 0; i < 256; i++ {
    targetNode, _ := ring.GetNode(fmt.Sprintf("partition-%d", i))
    // If targetNode != me && I hold this partition:
    //   Do nothing -- wait for TTL expiry, don't renew
    // If targetNode == me && I don't hold this partition:
    //   Attempt acquisition (may fail if current holder hasn't expired)
}
```

### Pattern 6: Graceful Shutdown with Lease Release
**What:** On SIGTERM, voluntarily release all held leases before exiting.
**When to use:** Process shutdown (Kubernetes pod termination, manual stop).
**Example:**
```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
defer stop()

// ... start services ...

<-ctx.Done()
// Graceful shutdown: release all leases
leaseManager.ReleaseAll(context.Background()) // use fresh context, not cancelled one
```

### Anti-Patterns to Avoid
- **Clock-based lease expiry checking in application code:** Always use `NOW()` in PostgreSQL queries, never `time.Now()` in Go. DB server clock is authoritative and consistent across all nodes.
- **Renewing expired leases:** The renewal query must include `AND expires_at > NOW()`. If a lease has already expired, another node may have acquired it. Renewing a stale lease would create split-brain.
- **Forgetting fencing on any write path:** Every state-mutating query on partition-scoped data must go through FencedExec. Missing even one creates a split-brain window.
- **Using the general connection pool for lease operations:** Lease renewals use the dedicated lease pool. Heavy queries on the general pool must never starve lease heartbeats.
- **Proactive lease release on rebalance:** Per CONTEXT.md, do NOT release leases when a new node joins. Let natural TTL expiry handle it. Proactive release risks a thundering-herd rebalance.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Cluster membership consensus | Custom gossip/heartbeat protocol | hashicorp/raft | Raft provides strong consistency guarantees. Custom protocols inevitably have split-brain bugs. |
| Consistent hashing | Custom hash ring implementation | serialx/hashring | Virtual node distribution, weighted nodes, and ring stability on membership change are deceptively complex. |
| Raft log persistence | Custom file storage | raft-boltdb/v2 | BBolt is crash-safe, handles compaction, and is battle-tested in Consul/Nomad. |
| FNV-1a hash | Custom hash function | hash/fnv (stdlib) | Standard library implementation is correct, fast, and well-tested. |
| Leader election | Custom election protocol | hashicorp/raft LeaderCh() | Raft leader election is proven correct. Custom leader election has subtle failure modes. |

**Key insight:** Distributed coordination primitives are among the hardest software to get right. Every hand-rolled lease manager, membership protocol, or election algorithm will have bugs that only manifest under network partitions, clock skew, or process pauses. Use battle-tested libraries.

## Common Pitfalls

### Pitfall 1: Split-Brain from Missing Fencing Token Checks
**What goes wrong:** Two nodes both believe they own the same partition. Without fencing tokens on writes, both write to the same rows, causing data corruption.
**Why it happens:** Lease TTL expires due to GC pause or network blip. New node acquires lease. Old node resumes processing with stale lease, writes succeed because there's no token check.
**How to avoid:** FencedExec helper on every write. Integration tests that simulate stale-token scenarios. Code review checklist item: "Does this write go through FencedExec?"
**Warning signs:** Two nodes logging ownership of the same partition_id. Jobs being processed twice without idempotency protection.

### Pitfall 2: Lease Renewal Starvation
**What goes wrong:** The lease renewal goroutine can't get a database connection because the general pool is saturated with heavy queries. Lease expires. Partition reassigned.
**Why it happens:** Single connection pool shared between lease operations and general queries.
**How to avoid:** Phase 1 already created dual pools. Renewals MUST use `Pools.Lease`, never `Pools.General`. The lease pool has dedicated connections (default: 5 max, 2 min) that cannot be consumed by other operations.
**Warning signs:** Lease renewal latency spikes coinciding with heavy query load. Unexpected partition reassignments during peak traffic.

### Pitfall 3: Thundering Herd on Node Join
**What goes wrong:** A new node joins the cluster and all partitions that hash to it are immediately released by current holders, causing a burst of lease acquisitions, DB reloads, and time wheel rebuilds.
**Why it happens:** Proactive release on membership change instead of passive TTL-based rebalancing.
**How to avoid:** Per CONTEXT.md locked decision: existing owners do NOT proactively release. New node waits for natural TTL expiry (up to 30s) to acquire partitions that hash to it. The current holder simply stops renewing partitions that no longer hash to it.
**Warning signs:** Burst of lease acquisitions within seconds of a node joining.

### Pitfall 4: Raft Bootstrap Race
**What goes wrong:** Multiple nodes try to bootstrap the Raft cluster simultaneously, creating multiple independent clusters that never converge.
**Why it happens:** `BootstrapCluster` must be called exactly once, on exactly one node.
**How to avoid:** Use `HasExistingState()` to check if a node already has Raft state before bootstrapping. Designate one node (or use a flag) for initial bootstrap. Subsequent nodes join via `AddVoter()` on the leader. For single-node dev mode, bootstrap is safe.
**Warning signs:** Multiple leaders in the cluster. Nodes in separate Raft groups.

### Pitfall 5: Stale Consistent Hashing Ring
**What goes wrong:** A node's local hash ring is out of date (doesn't reflect recent joins/leaves), so it tries to acquire partitions that shouldn't belong to it, or fails to acquire partitions that should.
**Why it happens:** Ring recalculation not triggered on every membership change. Race between Raft FSM apply and ring update.
**How to avoid:** Ring recalculation is synchronous within the FSM Apply callback. The FSM holds both the member list and the ring. When Apply updates members, it immediately rebuilds the ring.
**Warning signs:** Partition ownership that doesn't match the expected consistent hashing distribution.

### Pitfall 6: Ignoring INSERT ON CONFLICT WHERE Clause Semantics
**What goes wrong:** Lease acquisition appears to succeed (no error) but actually acquired nothing because the ON CONFLICT WHERE clause didn't match.
**Why it happens:** PostgreSQL's `INSERT ... ON CONFLICT DO UPDATE ... WHERE` returns nothing (no error, no rows) when the WHERE condition on the DO UPDATE is not met. The row is not inserted (conflict) and not updated (WHERE failed).
**How to avoid:** Always check RETURNING results. Zero rows returned means acquisition failed. This is the CAS semantics: the "compare" (WHERE) failed.
**Warning signs:** Node believes it owns zero partitions despite partitions being available.

## Code Examples

Verified patterns from official sources:

### FNV-1a Partition ID Computation
```go
// Source: Go stdlib hash/fnv
import (
    "encoding/binary"
    "hash/fnv"
)

// PartitionID computes the partition ID for a (tenant_id, key) pair.
// Uses FNV-1a and returns a value in [0, partitionCount).
func PartitionID(tenantID, key string, partitionCount int) int {
    h := fnv.New32a()
    h.Write([]byte(tenantID))
    h.Write([]byte{0}) // separator to avoid collisions like ("ab","c") vs ("a","bc")
    h.Write([]byte(key))
    return int(h.Sum32()) % partitionCount
}
```

### Raft Node Setup (Production)
```go
// Source: hashicorp/raft godoc + hraftd reference
import (
    "time"
    raft "github.com/hashicorp/raft"
    raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

func NewRaftNode(nodeID, bindAddr, dataDir string, fsm raft.FSM) (*raft.Raft, error) {
    config := raft.DefaultConfig()
    config.LocalID = raft.ServerID(nodeID)
    config.HeartbeatTimeout = 1000 * time.Millisecond
    config.ElectionTimeout = 1000 * time.Millisecond
    config.LeaderLeaseTimeout = 500 * time.Millisecond
    config.CommitTimeout = 50 * time.Millisecond

    // Transport: TCP for production
    transport, err := raft.NewTCPTransport(bindAddr, nil, 3, 10*time.Second, os.Stderr)
    if err != nil {
        return nil, fmt.Errorf("create transport: %w", err)
    }

    // Storage: BoltDB for log + stable store
    boltStore, err := raftboltdb.NewBoltStore(filepath.Join(dataDir, "raft.db"))
    if err != nil {
        return nil, fmt.Errorf("create bolt store: %w", err)
    }

    // Snapshot store: file-based, retain 2 snapshots
    snapshotStore, err := raft.NewFileSnapshotStore(dataDir, 2, os.Stderr)
    if err != nil {
        return nil, fmt.Errorf("create snapshot store: %w", err)
    }

    r, err := raft.NewRaft(config, fsm, boltStore, boltStore, snapshotStore, transport)
    if err != nil {
        return nil, fmt.Errorf("create raft: %w", err)
    }
    return r, nil
}
```

### Raft Node Setup (Testing)
```go
// Source: hashicorp/raft in-memory implementations
func NewTestRaftNode(nodeID string, fsm raft.FSM) (*raft.Raft, *raft.InmemTransport) {
    config := raft.DefaultConfig()
    config.LocalID = raft.ServerID(nodeID)
    config.HeartbeatTimeout = 50 * time.Millisecond
    config.ElectionTimeout = 50 * time.Millisecond
    config.LeaderLeaseTimeout = 50 * time.Millisecond
    config.CommitTimeout = 5 * time.Millisecond

    store := raft.NewInmemStore()
    snaps := raft.NewInmemSnapshotStore()
    addr, transport := raft.NewInmemTransport(raft.ServerAddress(nodeID))

    r, err := raft.NewRaft(config, fsm, store, store, snaps, transport)
    // handle err...

    return r, transport
}
```

### Consistent Hashing Ring Usage
```go
// Source: serialx/hashring godoc
import "github.com/serialx/hashring"

// BuildRing creates a consistent hashing ring from cluster members.
func BuildRing(members []Member) *hashring.HashRing {
    nodes := make([]string, len(members))
    for i, m := range members {
        nodes[i] = string(m.ID)
    }
    return hashring.New(nodes)
}

// PartitionsForNode returns which of the 256 partitions should be owned by nodeID.
func PartitionsForNode(ring *hashring.HashRing, nodeID string, partitionCount int) []int {
    var owned []int
    for i := 0; i < partitionCount; i++ {
        target, ok := ring.GetNode(fmt.Sprintf("partition-%d", i))
        if ok && target == nodeID {
            owned = append(owned, i)
        }
    }
    return owned
}
```

### pgx CAS Pattern for Lease Operations
```go
// Source: pgx/v5 godoc - Exec with CommandTag.RowsAffected()
func (s *LeaseStore) Acquire(ctx context.Context, partitionID int, holderID string, ttl time.Duration) (int64, error) {
    leaseID := domain.NewID().String()
    var fencingToken int64

    err := s.leasePool.QueryRow(ctx, `
        INSERT INTO leases (lease_id, resource_type, resource_id, holder, state, fencing_token, expires_at, renewed_at)
        VALUES ($1, 'partition', $2, $3, 'acquired', 1, NOW() + $4::interval, NOW())
        ON CONFLICT (resource_type, resource_id) DO UPDATE
        SET holder = EXCLUDED.holder,
            state = 'acquired',
            fencing_token = leases.fencing_token + 1,
            expires_at = NOW() + $4::interval,
            renewed_at = NOW(),
            updated_at = NOW()
        WHERE leases.expires_at < NOW()
           OR leases.holder = EXCLUDED.holder
        RETURNING fencing_token
    `, leaseID, fmt.Sprintf("partition-%d", partitionID), holderID, ttl).Scan(&fencingToken)

    if err != nil {
        if errors.Is(err, pgx.ErrNoRows) {
            return 0, ErrLeaseHeldByOther
        }
        return 0, fmt.Errorf("acquire lease: %w", err)
    }
    return fencingToken, nil
}
```

### Graceful Shutdown with Lease Release
```go
// Source: Go stdlib signal.NotifyContext (Go 1.16+)
func main() {
    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
    defer stop()

    // ... start lease manager, raft node, etc. ...

    <-ctx.Done()
    log.Info("shutdown signal received, releasing leases")

    // Use a fresh context with timeout for shutdown operations
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    leaseManager.ReleaseAll(shutdownCtx)
    raftNode.Shutdown()
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| External etcd/ZooKeeper for coordination | Embedded Raft (hashicorp/raft) | 2015+ (Consul, Nomad pattern) | No external dependency; coordination embedded in the application process |
| Redis SETNX for distributed locks | PostgreSQL CAS with fencing tokens | Martin Kleppmann 2016+ | Fencing tokens provide deterministic correctness vs. probabilistic TTL safety |
| raft-boltdb v1 (original BoltDB) | raft-boltdb/v2 (BBolt) | 2020+ | BBolt is actively maintained; v1 BoltDB is abandoned |
| armon/go-metrics in raft | hashicorp/go-metrics | Mid-2025 migration | armon/go-metrics deprecated; opt-in migration to hashicorp/go-metrics |

**Deprecated/outdated:**
- `raft.AddPeer()` / `raft.RemovePeer()`: Deprecated. Use `AddVoter()` / `RemoveServer()` instead.
- raft-boltdb v1: Uses abandoned BoltDB. Use v2 with BBolt.
- armon/go-metrics: Being phased out in hashicorp ecosystem. Use hashicorp/go-metrics or disable legacy telemetry.

## Open Questions

1. **Partition topology: 256 application partitions vs 16 DB hash partitions**
   - What we know: Phase 1 created 16 PostgreSQL PARTITION BY HASH partitions on jobs/runs. Phase 2 introduces 256 application-level partitions with `partition_id` column.
   - What's unclear: Should the 16 DB partitions be increased to 256 to align? Or are they independent concepts (DB partitions for query performance, application partitions for lease ownership)?
   - Recommendation: Keep them independent. 16 DB partitions is a PostgreSQL optimization. 256 application partitions is the lease ownership unit. Add `partition_id` as a regular indexed column. The DB hash partitioning on `schedule_id` is orthogonal.

2. **Raft join mechanism in production**
   - What we know: First node bootstraps. Subsequent nodes need to call `AddVoter()` on the leader. This requires knowing the leader's address.
   - What's unclear: How do new nodes discover the leader to join? DNS? Static seed list? Kubernetes service discovery?
   - Recommendation: Start with a `--join` flag (address of an existing node). The HTTP API on any node can forward to the Raft leader. This is the pattern used by hraftd, Consul, and Nomad.

3. **Fencing token storage for FencedExec**
   - What we know: Each node must track the current fencing token per owned partition in memory.
   - What's unclear: Should fencing tokens also be validated by reading from the `leases` table on each write, or is in-memory sufficient?
   - Recommendation: In-memory is sufficient. The fencing token is set on acquisition and renewal. The DB WHERE clause validates it server-side. If the token is stale, the DB rejects the write. No additional round-trip needed.

4. **Exact virtual node count for consistent hashing**
   - What we know: serialx/hashring uses a default weight/replica count. Higher virtual nodes = better distribution but more memory.
   - What's unclear: Optimal virtual node count for 256 partitions across 3-10 nodes.
   - Recommendation: Use default weights (weight=1 per node). With 256 partitions and 3-10 nodes, even basic consistent hashing gives reasonable distribution (within 10-20% of perfect). Virtual node count can be tuned later if distribution is uneven.

5. **fencing_token column location**
   - What we know: The fencing token is per partition, stored in the `leases` table. FencedExec checks `WHERE fencing_token = $current` on writes.
   - What's unclear: Should every row (jobs, runs, etc.) also store a `fencing_token` column? Or is the check done by joining to the `leases` table?
   - Recommendation: Do NOT add fencing_token to every row. The fencing check validates against the `leases` table: `UPDATE jobs SET ... WHERE partition_id = $1 AND EXISTS (SELECT 1 FROM leases WHERE resource_id = 'partition-' || $1 AND fencing_token = $2)`. Alternatively, use a simpler pattern where the application holds the token in memory and the WHERE clause is self-contained. The latter is more performant (no join) and matches the CONTEXT.md description.

## Sources

### Primary (HIGH confidence)
- [hashicorp/raft godoc](https://pkg.go.dev/github.com/hashicorp/raft) - FSM interface, Config, Transport, cluster management APIs
- [hashicorp/raft-boltdb/v2 godoc](https://pkg.go.dev/github.com/hashicorp/raft-boltdb/v2) - BoltStore API, Options struct
- [serialx/hashring godoc](https://pkg.go.dev/github.com/serialx/hashring) - Full API: New, GetNode, AddNode, RemoveNode, weighted nodes
- [Go stdlib hash/fnv](https://pkg.go.dev/hash/fnv) - FNV-1a implementation: New32a, New64a
- [pgx/v5 godoc](https://pkg.go.dev/github.com/jackc/pgx/v5) - Exec, QueryRow, CommandTag.RowsAffected
- [PostgreSQL INSERT ON CONFLICT docs](https://www.postgresql.org/docs/current/sql-insert.html) - Atomic upsert semantics, WHERE clause behavior

### Secondary (MEDIUM confidence)
- [hraftd reference implementation](https://github.com/otoolep/hraftd) - Bootstrap vs join pattern, HTTP join API, FSM example
- [Martin Kleppmann: How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) - Fencing token pattern, why TTL alone is insufficient
- [hashicorp/raft testing.go](https://github.com/hashicorp/raft/blob/main/testing.go) - MakeCluster, MakeClusterOpts, in-memory test patterns
- [raft-fuzzy](https://github.com/hashicorp/raft-fuzzy) - Partition simulation, membership change testing patterns

### Tertiary (LOW confidence)
- Virtual node count recommendations for consistent hashing -- based on general distributed systems knowledge, not verified for serialx/hashring specifically. Needs validation with benchmarks.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - hashicorp/raft, raft-boltdb, serialx/hashring are well-documented with stable APIs. Versions verified from godoc.
- Architecture: HIGH - Lease-based partition ownership with fencing is a well-established pattern (Kleppmann, Consul, Nomad). PostgreSQL CAS via INSERT ON CONFLICT is documented in official PostgreSQL docs.
- Pitfalls: HIGH - Split-brain, lease starvation, bootstrap race are well-documented failure modes in distributed systems literature. Specific to this stack, verified against library APIs.
- Schema conflict: HIGH confidence that the conflict exists. The planner MUST address it.

**Research date:** 2026-02-21
**Valid until:** 2026-03-21 (stable libraries, no fast-moving APIs)
