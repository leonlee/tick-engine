# Requirements: Tick Engine

**Defined:** 2026-02-25
**Core Value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing -- correctness over latency.

## v1.1 Requirements

Requirements for the Runtime Engine milestone. Each maps to roadmap phases.

### Time Wheel (TWHL)

- [x] **TWHL-01**: Per-partition memory wheel with 1-second tick and 60-slot circular buffer dispatches due jobs each tick
- [x] **TWHL-02**: DB minute-buckets serve as source of truth with indexed column for efficient promotion queries
- [x] **TWHL-03**: Configurable promotion window per node loads upcoming DB minute-buckets into memory wheel (default 2 minutes lookahead)
- [x] **TWHL-04**: On partition rebalance, new owner rebuilds memory wheel from DB and reconciles in-flight jobs with misfire policies

### WebSocket Dispatch (WSKT)

- [x] **WSKT-01**: Executors establish persistent WebSocket connections to scheduler with authentication
- [x] **WSKT-02**: Scheduler pushes job dispatch messages to connected executors (executors are stateless, never touch DB)
- [x] **WSKT-03**: Executors report job results (success/failure) back to scheduler via WebSocket
- [x] **WSKT-04**: Executors handle reconnection on drop; scheduler reassigns jobs only after executor reconnects

### DAG Resolution (DAG)

- [x] **DAG-01**: Jobs with upstream dependencies enter `pending_deps` state and transition to `queued` when all upstreams succeed
- [x] **DAG-02**: "Any" resolution mode unblocks downstream when first upstream completes successfully
- [x] **DAG-03**: "Threshold" resolution mode unblocks downstream when N-of-M upstreams complete
- [x] **DAG-04**: Jobs stuck in `pending_deps` beyond configurable timeout transition to `dep_failed`

### Backpressure (BKPR)

- [x] **BKPR-01**: Materializer checks per-tenant queue depth before creating jobs and throttles above threshold
- [x] **BKPR-02**: Scheduler tracks executor capacity via WebSocket heartbeat acks and suppresses dispatch when full
- [x] **BKPR-03**: Hysteresis-based backpressure with dual thresholds (high/low water) and minimum hold time

### Control Plane (CTRL)

- [x] **CTRL-01**: Operator can pause and resume schedules via commands pushed over WebSocket
- [x] **CTRL-02**: Operator can drain an executor (stop new work, complete in-flight) via command
- [x] **CTRL-03**: All control plane commands carry command_id, version, and TTL for idempotent delivery

### Observability (OBSV)

- [x] **OBSV-01**: Prometheus `/metrics` endpoint exposes due lag, job latency, retry rates, misfire counts, lease churn
- [x] **OBSV-02**: All hot-path log lines include structured correlation fields (tenant_id, schedule_id, job_id, run_id)
- [x] **OBSV-03**: Queue depth and WebSocket connection count exposed as Prometheus gauges
- [x] **OBSV-04**: Label allowlist enforced at metric registration to prevent cardinality explosion

### History (HIST)

- [x] **HIST-01**: API to query job history with filtering by tenant, schedule, status, and time range
- [x] **HIST-02**: API to query run history and view job detail with full run history

### Retention (RETN)

- [x] **RETN-01**: Background process deletes completed jobs/runs older than configurable TTL (default 30 days) in batches
- [x] **RETN-02**: Dead-letter entries retained 90 days, audit log 365 days, with separate configurable TTLs

## Future Requirements

Deferred to v1.2. Tracked but not in current roadmap.

### Backpressure

- **BKPR-04**: Per-tenant saturation override switches misfire policy under sustained overload
- **BKPR-05**: WebSocket-level backpressure signaling to executors

### Control Plane

- **CTRL-04**: Throttle command with in-memory override map for rate limiting

### History

- **HIST-03**: Schedule execution summary endpoint (aggregated success/failure rates over time)

### Retention

- **RETN-03**: Per-tenant configurable retention periods
- **RETN-04**: Table partitioning with pg_partman for instant partition-drop retention at high volume

### Observability

- **OBSV-05**: Distributed tracing via OpenTelemetry (defer until runtime is stable)

## Out of Scope

Explicitly excluded. Documented to prevent scope creep.

| Feature | Reason |
|---------|--------|
| Redis or cache tier between memory wheel and DB | Two tiers sufficient; adds operational complexity |
| Sub-second tick precision | 1-second granularity is the design target |
| gRPC transport | WebSocket chosen for executor connections |
| Executor DB access | Executors are stateless; scheduler owns all DB interaction |
| Dynamic DAG modification at runtime | Static DAG definitions validated at creation time are safer and sufficient |
| Data passing between dependent jobs (XCom-style) | Pushes scheduler toward workflow engine; jobs communicate through external stores |
| Built-in dashboard UI | Export to Prometheus/Grafana; infrastructure, not user-facing |
| Container/pod-per-task execution | Embedded executors via WebSocket |
| Job preemption | Complexity not justified; jobs complete or fail |
| Automated scaling decisions in control plane | Control plane is operator-driven, not autonomous |

## Traceability

Which phases cover which requirements. Updated during roadmap creation.

| Requirement | Phase | Status |
|-------------|-------|--------|
| TWHL-01 | Phase 7 | Complete |
| TWHL-02 | Phase 7 | Complete |
| TWHL-03 | Phase 7 | Complete |
| TWHL-04 | Phase 7 | Complete |
| WSKT-01 | Phase 8 | Complete |
| WSKT-02 | Phase 8 | Complete |
| WSKT-03 | Phase 8 | Complete |
| WSKT-04 | Phase 8 | Complete |
| DAG-01 | Phase 9 | Complete |
| DAG-02 | Phase 9 | Complete |
| DAG-03 | Phase 9 | Complete |
| DAG-04 | Phase 9 | Complete |
| BKPR-01 | Phase 13 | Complete |
| BKPR-02 | Phase 13 | Complete |
| BKPR-03 | Phase 13 | Complete |
| CTRL-01 | Phase 8 | Complete |
| CTRL-02 | Phase 8 | Complete |
| CTRL-03 | Phase 8 | Complete |
| OBSV-01 | Phase 6 | Complete |
| OBSV-02 | Phase 6 | Complete |
| OBSV-03 | Phase 13 | Complete |
| OBSV-04 | Phase 6 | Complete |
| HIST-01 | Phase 11 | Complete |
| HIST-02 | Phase 11 | Complete |
| RETN-01 | Phase 12 | Complete |
| RETN-02 | Phase 12 | Complete |

**Coverage:**
- v1.1 requirements: 26 total
- Mapped to phases: 26
- Unmapped: 0

---
*Requirements defined: 2026-02-25*
*Last updated: 2026-02-27 after gap closure phase creation*
