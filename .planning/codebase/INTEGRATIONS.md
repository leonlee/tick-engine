# External Integrations

**Analysis Date:** 2026-02-21

## Project Status

This is a **pre-implementation distributed scheduling system** currently in the design phase. No external integrations have been implemented yet. Integration requirements are defined in `/Users/lee/Workspace/oss/tick-engine/concepts.md`.

## APIs & External Services

**Task Handlers:**
- Arbitrary external services via HTTP/gRPC
- Handler reference: Defined in `schedule_definitions.handler_ref`
- Idempotency: Enforced via `idempotency_key` to guarantee exactly-once effects at handler
- Payload: Template-based, resolved at job materialization time

**Execution:**
- Executors invoke handler endpoints with job payload
- Timeout enforcement per job (`timeout_ms`)
- Retry policies with backoff before deadletter

## Data Storage

**Databases:**
- **Primary Store**: Relational database (not yet selected)
  - All schedule definitions, states, occurrences, jobs, runs
  - Dependency graph and state
  - Lease ownership records
  - Audit logs
  - Dead letter queue
  - Connection: Parameters TBD in `.env` or config
  - Schema: See `concepts.md` for full schema definition

**File Storage:**
- Not applicable - All state stored in relational database

**Caching:**
- **In-Memory Time Wheel (Optional)**: Per-partition memory cache for near-term tasks
  - Hot path optimization for upcoming schedules
  - DB remains durable source of truth
  - Reconciliation on node restart

## Authentication & Identity

**Tenant Isolation:**
- Multi-tenant system with isolation boundaries per tenant
- Tenant ID required for all operations
- Quotas and resource policies enforced per tenant

**Authorization:**
- Schedule/definition modification requires authz (mechanism TBD)
- Control plane commands require authentication and authorization
- Payload encryption recommended for sensitive task data

**Admin/Control Plane:**
- Manager API secured (credentials mechanism TBD)
- Executor heartbeat and lease renewal authenticated (token-based, TBD)

## Monitoring & Observability

**Error Tracking:**
- Dead letter queue for jobs exhausting retry limits
- Failed job state transitions logged
- Run error and result codes captured

**Logs:**
- Audit logs for all schedule changes and manual interventions
- Run execution logs (start, end, results, errors)
- Deployment-specific logging framework (TBD)

**Metrics (Expected):**
- Due lag per partition
- Job latency (scheduled_time to completion)
- Retry rates and distributions
- Misfire counts and policies applied
- Lease churn and rebalancing events
- Queue depth and throughput

## CI/CD & Deployment

**Hosting:**
- Multi-node distributed deployment
- Horizontal scale-out via partition leasing
- No specific platform mandated (cloud-agnostic design)

**Deployment Model:**
- Manager nodes: Control plane, API server, definition store
- Scheduler nodes: Occurrence materialization and job enqueuing
- Executor nodes: Embedded in business services or standalone workers

**CI Pipeline:**
- Not yet configured

## Environment Configuration

**Required Env Vars (TBD):**
- Database connection string / credentials
- Lease TTL and renewal intervals
- Batch sizes for occurrence materialization and job dispatch
- Promotion window size (for time wheel variant)
- Time wheel tick size
- Tenant quota limits and resource policies
- Grace window for misfire policy
- Authentication credentials (if external auth system)

**Secrets Location:**
- To be determined - Recommend secure vault (e.g., HashiCorp Vault, cloud provider secrets)

## Webhooks & Callbacks

**Incoming Webhooks:**
- Not applicable - System is a job scheduler, not a webhook receiver

**Outgoing Webhooks/Signaling:**
- **Push Hints**: Best-effort job hints via WebSocket or gRPC streams to executors
  - Include routing metadata: partition_key, queue, task_type
  - Executors may drop or throttle hint-triggered pulls
  - Not authoritative - DB lease is the source of truth

- **Push Commands**: Control plane signals via persistent connections
  - Pause/resume partitions or tenants
  - Executor drain (stop leasing new jobs)
  - Partition rebalancing and handoff
  - Configuration reload
  - Concurrency throttling
  - Require: command_id, version, TTL for idempotency
  - Require: ack/heartbeat confirmation
  - Require: authentication and authorization

**Poll Path:**
- **Pull-Based Job Claiming**: Authoritative mechanism
  - Executors pull and lease jobs from durable store
  - Only DB leases grant ownership
  - Safe fallback when push hints are unavailable

## Dependency Resolution

**Internal DAG:**
- Dependencies form directed acyclic graph (cycles rejected at creation)
- Three resolution modes: `all` (all upstream complete), `any` (one upstream complete), `threshold` (N upstream complete)
- Optional timeout on dependencies (fails or unblocks based on policy)
- Dependent jobs blocked in `pending` state until dependencies met

**Completion Events:**
- Job/schedule completion triggers dependency resolution
- Dependent jobs transition to `ready` state when conditions met
- Resolver service updates dependency_state and releases dependents

## Failover & High Availability

**Lease-Based Ownership:**
- Partitions and in-flight jobs owned via leases
- Lease TTL and renewal prevent split-brain
- Fencing tokens on leases for concurrent access safety
- Expired leases reclaimed by new owners (recovery from node failure)

**Recovery Guarantees:**
- Scheduler crash: Lease expires, another scheduler replays due windows, dedupe prevents duplicates
- Executor crash: Job lease expires, job returns to `queued`, idempotency prevents double effects
- DB outage: Pause materialization/dispatch, resume with misfire policy when recovered

**Misfire Handling:**
- Five policies for past-due occurrences:
  - `skip`: Drop missed occurrences
  - `fire_now`: Run exactly once ASAP
  - `catch_up`: Run all missed (optionally capped)
  - `next_only`: Skip past, schedule only next
  - `clamp`: Treat past as "now", run once
- Grace window configurable per schedule
- Backpressure override to `skip` or `next_only` under saturation

---

*Integration audit: 2026-02-21*
*Note: This is a design-phase project. All integrations are planned, not yet implemented.*
