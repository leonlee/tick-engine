# Codebase Concerns

**Analysis Date:** 2026-02-21

## Tech Debt

**Dual-Layer Index Complexity (Memory + Database):**
- Issue: The proposed multi-tier time wheel design introduces significant operational and maintenance complexity by layering a memory-based index (Tier 0) on top of database buckets (Tier 1). This requires synchronization between layers, reconciliation logic, and careful management of promotion windows.
- Files: Conceptual design in `concepts.md` (lines 247-280)
- Impact: Implementation risk is high - bugs in promotion logic, dedupe failures, or partition rebalancing can cause duplicate job materializations or missed occurrences. Recovery requires complex reconciliation.
- Fix approach: Start with simpler single-index DB-backed design (scan `next_fire_time` with batching). Only adopt time wheel if load testing proves necessary. Build comprehensive integration tests for promotion and reconciliation before operating at scale.

**Occurrence Deduplication Across Partition Rebalancing:**
- Issue: When a partition moves to a new worker, both workers could temporarily see overlapping time windows and attempt to materialize the same occurrences. The dedupe key (`schedule_id`, `scheduled_time`) must be unique, but concurrent writes during rebalancing could race.
- Files: Conceptual design in `concepts.md` (lines 263-265, 370-372)
- Impact: Duplicate job creation despite dedupe constraints; potential duplicate task execution if idempotency enforcement at executor level is not perfect.
- Fix approach: Implement strict lease semantics with fencing tokens (generation-based). Old partition owner must abort all ongoing materializations before new owner acquires lease. Use compare-and-swap on unique dedupe key inserts.

**Lease TTL and Flapping:**
- Issue: Lease renewal frequency must balance two competing demands: short TTLs for fast recovery (high churn, CPU cost) vs. long TTLs for stability (slow recovery, prolonged stalled state). The document acknowledges this (line 245) but provides no concrete guidance.
- Files: Conceptual design in `concepts.md` (lines 200-202, 242-245)
- Impact: Under high load or network jitter, workers can enter flapping behavior where leases are constantly reacquired, thrashing the scheduler and causing duplicate work. Conversely, long TTLs delay recovery from real failures.
- Fix approach: Start with conservative TTL (e.g., 30-60s) and implement metrics for lease churn. Use exponential backoff on renewal failures. Monitor for flapping patterns (>N rebalances per minute). Implement fast lease reclaim for known-dead workers (via heartbeat monitoring).

## Known Risks

**Clock Skew and Time Wheel Precision:**
- Problem: The document assumes coordinated time across nodes (line 410). Time skew can cause occurrences to materialize late, early, or be skipped. The multi-tier time wheel's coarse bucket granularity (minute/hour/day) further increases jitter.
- Files: Conceptual design in `concepts.md` (lines 256-259, 410)
- Trigger: Clock drift on worker nodes, NTP desynchronization, or clock jumps during DST transitions.
- Workaround: Enforce UTC-only timekeeping, use NTP with tight bounds, accept that millisecond precision is not guaranteed.

**Misfire Policy Ambiguity Under Backpressure:**
- Problem: The document describes backpressure override (line 225: "backpressure_policy: Override to skip or next_only") but does not define how decisions are made, who decides, or how this interacts with per-schedule grace windows.
- Files: Conceptual design in `concepts.md` (lines 222-225, 390-393)
- Trigger: When queue depth exceeds saturation threshold or tenant quota is reached.
- Workaround: Document exact thresholds and decision tree. Implement backpressure detection with hysteresis to avoid oscillation. Consider using per-tenant rate limiting instead of last-minute misfire override.

**Dependency Timeout Semantics:**
- Problem: The dependency model specifies timeouts (line 193: `timeout_at`) but does not clearly define whether a timeout fails, unblocks, or both the dependent job. Recovery from timeout is underspecified.
- Files: Conceptual design in `concepts.md` (lines 192-194, 237-240, 388)
- Trigger: Upstream task takes longer than expected, or dependency chain is deep.
- Workaround: Implement two timeout modes: `FAIL` (mark dependent as failed) and `UNBLOCK` (mark as ready even if upstream is incomplete). Make this configurable per dependency.

## Security Considerations

**Payload Encryption Not Detailed:**
- Risk: The document mentions "Payload encryption for sensitive task data" (line 117) but does not specify encryption mechanism, key management, or when decryption occurs (at scheduler, executor, or handler level).
- Files: Conceptual design in `concepts.md` (line 117)
- Current mitigation: None specified.
- Recommendations: Define encryption boundary clearly. If tasks contain secrets, encrypt at definition time in control plane and decrypt at executor only. Use envelope encryption with tenant-scoped keys. Ensure logs do not leak plaintext payloads.

**Tenant Isolation Enforcement:**
- Risk: The design assumes tenant isolation as a boundary (line 115: "Tenant isolation for data and quotas") but does not specify isolation mechanisms. Without row-level security or connection pooling per tenant, a query compromise could expose all tenant data.
- Files: Conceptual design in `concepts.md` (line 115, 169)
- Current mitigation: Implied by schema (tenant_id in every table) but enforcement mechanism not specified.
- Recommendations: Enforce tenant_id checks in all queries via ORM hooks or database policies. Use connection pooling per tenant if multi-tenancy is required. Audit permission checks on read/write operations.

**Command Ack and Replay Safety:**
- Risk: Push commands require idempotency (line 351: "command_id, version, ttl for idempotency and replay safety") but the replay mechanism and state machine for command acceptance is not detailed.
- Files: Conceptual design in `concepts.md` (lines 339-352)
- Current mitigation: Documented requirement but no implementation guidance.
- Recommendations: Define command state machine (pending -> ack'd -> applied). Store command_id + version as unique key to prevent replay. Implement command timeout and cleanup to avoid orphaned commands.

## Performance Bottlenecks

**Occurrence Materialization at High Volume:**
- Problem: Materializing all due occurrences into jobs at once could create a massive batch write that blocks other operations and exhausts DB connection pools.
- Files: Conceptual design in `concepts.md` (lines 374-378)
- Cause: No explicit batching limit or backpressure mechanism during materialization loop. Under 1000 QPS per node with many small schedules, this could be 10K+ occurrences per second.
- Improvement path: Implement configurable batch size (e.g., 1000 jobs/batch) with staggered inserts. Add circuit breaker to pause materialization if queue depth exceeds threshold. Monitor queue lag metric.

**Lease Renewal Under Heavy Load:**
- Problem: Every partition worker must renew leases frequently. At scale (100+ partitions per node), this becomes a significant write bottleneck, especially with short TTLs.
- Files: Conceptual design in `concepts.md` (lines 200-202, 241-245)
- Cause: No batching or async renewal strategy described.
- Improvement path: Batch lease renewals into a single write. Use async renewal with catch-up logic on read. Consider heartbeat-based lease semantics (worker sends "I'm alive" signal, no renewal needed if recent heartbeat exists).

**Dependency Resolution Scan:**
- Problem: On every job completion, the system must find all dependent jobs by querying `to_job_id` in `dependency_states`. If a single job has thousands of dependents, this query becomes expensive.
- Files: Conceptual design in `concepts.md` (lines 192-198, 237-240)
- Cause: No inverse index on to_job_id -> from_job_id relationships.
- Improvement path: Add composite index on `(tenant_id, to_job_id)` with explicit covering index for common queries. Consider fan-out strategy: instead of scanning all dependents, mark dependency_state as `ready` in bulk.

## Fragile Areas

**Partition Rebalancing Without Data Loss:**
- Files: Conceptual design in `concepts.md` (lines 88-92, 370-372)
- Why fragile: Rebalancing is a critical operation that must transfer ownership of all in-flight materialization and dispatch state. If the old worker crashes mid-rebalance, or new worker doesn't properly reconcile from DB, jobs can be duplicated or lost.
- Safe modification: Implement explicit rebalance handoff protocol: (1) old worker pauses new occurrences, (2) transfers in-memory wheel state (optional), (3) new worker rebuilds from DB and publishes it's ready, (4) old worker acks and commits. Requires multiple round-trips and careful state verification.
- Test coverage: Need comprehensive rebalance tests covering: partial transfer, old worker crash during transfer, network partition during handoff, concurrent job completions during rebalance.

**Dedupe Key Collision Under Generation Changes:**
- Files: Conceptual design in `concepts.md` (lines 230, 263-264)
- Why fragile: If a schedule definition changes and generation increments, the same scheduled_time could produce occurrences with different dedupe_keys. Implementation must track which generation produced which occurrence to avoid stale dedupes blocking new occurrences.
- Safe modification: Include generation in dedupe key: `(schedule_id, scheduled_time, generation)`. Update all code that constructs or queries dedupe_key to include generation.
- Test coverage: Test schedule updates that change cron expression, timezone, or generate new occurrences at same times.

**Memory Wheel Synchronization During Restart:**
- Files: Conceptual design in `concepts.md` (lines 262, 265-266)
- Why fragile: On restart, the scheduler must rebuild memory wheels from DB. If DB scan is incomplete or DB is offline, the worker could start missing occurrences. No explicit reconciliation loop is described.
- Safe modification: Implement post-restart reconciliation: scan all due buckets from time_now - grace_window to time_now + promotion_window. Mark any skipped occurrences based on state. Require explicit "ready to serve" signal before accepting new leases.
- Test coverage: Simulate restarts at various points in promotion cycle, verify no lost or duplicated occurrences.

## Scaling Limits

**Partition Count and Rebalancing Overhead:**
- Current capacity: Design assumes horizontal sharding by partition. No guidance on partition count.
- Limit: As partition count increases, rebalancing becomes more expensive (more metadata to move, more DB scan to reconcile). At 10K partitions per cluster, rebalancing could take hours.
- Scaling path: Keep partition count moderate (100-1000 per cluster). Use multi-level sharding if needed: by tenant, then by schedule_id, then by time bucket. Implement incremental rebalancing that moves partitions one at a time, not all at once.

**Memory Wheel Size at High QPS:**
- Current capacity: Memory wheel holds tasks "due in the next N minutes/hours" (line 257). No concrete guidance on N or memory footprint.
- Limit: With 1000 QPS, materializing all due tasks into memory could be 60K+ tasks per minute. If promotion window is 1 hour, that's 3.6M tasks in memory. Each task entry (even minimal) consumes 100+ bytes = 360MB+ per partition.
- Scaling path: Use tiered memory: hot (current tick), warm (next N ticks), and cold (DB). Implement spilling: if memory wheel exceeds threshold, demote older entries back to DB.

**Dependency Resolution DAG Complexity:**
- Current capacity: Design allows arbitrary DAGs with threshold dependencies. No limit on chain depth or fan-out.
- Limit: Deep chains (>10 levels) and high fan-out (one job with 1000 dependents) cause cascading updates and resolution storms.
- Scaling path: Enforce DAG depth limits (e.g., max 5 levels). Warn on high fan-out. Implement batch dependency resolution instead of per-job resolution.

## Dependencies at Risk

**Consensus and Lease Semantics:**
- Risk: The design uses leases as the foundation for safety (lines 242-245, 369-372). If lease implementation is flawed (e.g., non-atomic compare-and-swap, missing fencing tokens), split-brain is possible: two workers both think they own the same partition.
- Impact: Duplicate job execution, missed occurrences, inconsistent state.
- Migration plan: Use battle-tested lease libraries or databases with strong isolation. PostgreSQL with explicit locking or DynamoDB with atomic updates are better than custom lease code. Test split-brain scenarios explicitly.

**Idempotency Key Enforcement:**
- Risk: The design requires idempotency keys at executor level (lines 382, 234-235). If executors don't enforce uniqueness, duplicate effects are possible despite at-least-once semantics.
- Impact: Double-charging, duplicate notifications, inconsistent business logic results.
- Migration plan: Make idempotency key enforcement mandatory in executor framework. Provide SDKs that hide non-idempotent operations. Audit executors for hardcoded calls that lack idempotency.

## Missing Critical Features

**No Explicit Admission Control or Load Shedding:**
- Problem: The design mentions quotas and backpressure (lines 393) but does not specify how to reject excess jobs or gracefully degrade under overload. Without explicit shedding, the system will queue indefinitely and cascade failures backward.
- Blocks: Cannot build production system that maintains SLA under sustained overload.
- Recommendation: Implement explicit admission control: reject new jobs if queue depth > threshold. Implement load shedding policies (fail old jobs, fail low-priority jobs, fail low-SLA jobs). Publish rejected job metrics for alerting.

**No Explicit Observability Model:**
- Problem: Lines 108-111 mention observability requirements (metrics, tracing, audit logs) but do not specify which metrics are critical or how to instrument the system.
- Blocks: Cannot debug production issues or identify bottlenecks without explicit tracing and metrics.
- Recommendation: Define key metrics: occurrence_lag_ms, job_queue_depth, run_latency_p50/p99, retry_rate, misfire_rate, lease_churn_rate. Add trace IDs to every operation. Log state transitions with context (tenant_id, schedule_id, partition).

**No Explicit Canary or Safe Rollout Strategy:**
- Problem: Deploying new scheduler code could introduce bugs that cause mass duplicate materialization or missed occurrences. No strategy for safe rollout is described.
- Blocks: Cannot upgrade without risking data loss or massive duplicate blast.
- Recommendation: Implement feature flags for new logic. Use shadow/canary deployments: run new code alongside old, compare outputs, don't commit results. Implement kill switches to revert to previous behavior if anomalies are detected.

## Test Coverage Gaps

**Partition Rebalancing Scenarios:**
- What's not tested: Edge cases during rebalancing including partial transfer, old worker crash during transfer, network partition during handoff, concurrent job completions during rebalance, cascading rebalances (one rebalance triggers another).
- Files: Rebalancing logic in `concepts.md` (lines 88-92, 136, 370-372)
- Risk: Rebalancing is a critical path operation. Undetected bugs lead to duplicate jobs or lost occurrences.
- Priority: High

**Misfire Policy Under Saturation:**
- What's not tested: Interaction between per-schedule grace windows, per-tenant quotas, and global backpressure. What happens when multiple misfire triggers fire at once? How does system recover after saturation clears?
- Files: Misfire and backpressure logic in `concepts.md` (lines 222-225, 390-393)
- Risk: Misfire logic bugs can cause cascading failures or data loss.
- Priority: High

**Clock Skew and Time Wheel Precision:**
- What's not tested: Behavior when system clock jumps backward or forward. How does time wheel promotion handle skewed clocks? How does occurrence materialization timestamp work with skew?
- Files: Time wheel and clock handling in `concepts.md` (lines 410, 256-259)
- Risk: DST transitions, NTP corrections, or hardware issues cause cascading failures.
- Priority: High

**Lease Fencing and Split-Brain Prevention:**
- What's not tested: Scenarios where lease holder restarts and discovers old lease still alive. Token-based fencing against stale commands. Multiple workers both trying to renew same lease. Network partition where both halves renew.
- Files: Lease semantics in `concepts.md` (lines 241-245, 369-372)
- Risk: Split-brain leads to duplicate job execution and data inconsistency.
- Priority: High

**Dependency Resolution Correctness:**
- What's not tested: Deep dependency chains (5+ levels), high fan-out (1000 dependents), timeout resolution, failure propagation through DAG, cycle detection during update.
- Files: Dependency model in `concepts.md` (lines 237-240, 386-388)
- Risk: Dependent jobs stuck forever, cascading failures from one failed dependency.
- Priority: Medium

**Idempotency Key Enforcement:**
- What's not tested: Executor behavior when same job_id arrives twice, idempotency key collision across tenants, idempotency key TTL (when can old keys be forgotten), integration with retry logic.
- Files: Idempotency in `concepts.md` (lines 234-235, 382)
- Risk: Duplicate execution if idempotency enforcement fails.
- Priority: High

---

*Concerns audit: 2026-02-21*
