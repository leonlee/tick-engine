# Phase 2: Partition Lease Infrastructure - Context

**Gathered:** 2026-02-21
**Status:** Ready for planning

<domain>
## Phase Boundary

Scheduler nodes can acquire, hold, and release partition leases with fencing tokens that prevent split-brain corruption. Covers lease lifecycle, fencing enforcement, consistent-hashing-based assignment, and rebalancing when cluster membership changes. Does not cover occurrence materialization, job execution, or observability instrumentation.

</domain>

<decisions>
## Implementation Decisions

### Lease lifecycle
- 30-second TTL for partition leases
- Renew every 5 seconds (1/6 TTL) — gives 5 missed renewals before expiry
- On renewal failure: keep retrying until TTL expires, then stop processing that partition. The TTL IS the grace period.
- Batch renewal: single query renews all leases owned by a node atomically
- Dedicated lease connection pool (Phase 1 already created dual pools) — renewals never blocked by heavy queries
- On startup: brief delay (2-5s) before competing for leases to allow node stabilization
- On graceful shutdown (SIGTERM): voluntarily release all leases immediately so other nodes can pick them up without waiting for TTL
- Expose local debug endpoint (e.g., /debug/leases) showing owned partitions, TTL remaining, fencing tokens

### Rebalancing strategy
- Consistent hashing ring for partition-to-node assignment
- Node discovery via embedded Raft (hashicorp/raft) — nodes form a peer group, Raft consensus tracks cluster membership
- On membership change (node join/leave): existing owners do NOT proactively release. New node waits for natural TTL expiry to acquire partitions that hash to it. Simpler, rebalance takes up to one TTL cycle (30s).

### Fencing enforcement
- Fencing token is a monotonic integer per partition, incremented on each lease acquisition
- Validation via application-level WHERE clause — every state-mutating UPDATE/INSERT includes `WHERE fencing_token = $current`. Zero rows affected = stale token.
- Shared helper function (e.g., `FencedExec(ctx, partitionID, query)`) automatically injects fencing token checks — impossible to forget
- On stale token detection: stop processing that partition, then attempt to re-acquire the lease. If successful, resume with new token.

### Partition topology
- 256 fixed partitions
- Hash function: FNV-1a over `hash(tenant_id, key) % 256`
- partition_id stored on every row (schedules, jobs, runs) for efficient "all jobs in my partitions" queries
- partition_id is immutable — assigned at schedule creation time, never recomputed

### Claude's Discretion
- Exact startup delay duration within 2-5s range
- Raft storage backend choice (BoltDB, in-memory for tests, etc.)
- Raft transport configuration details
- Debug endpoint format and response structure
- Exact consistent hashing virtual node count

</decisions>

<specifics>
## Specific Ideas

- Lease renewal uses the dedicated lease connection pool from Phase 1's dual-pool setup
- hashicorp/raft for embedded consensus — no external etcd dependency
- FencedExec helper pattern ensures all future phases automatically get fencing protection without per-query boilerplate

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 02-partition-lease-infrastructure*
*Context gathered: 2026-02-21*
