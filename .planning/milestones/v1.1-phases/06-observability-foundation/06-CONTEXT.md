# Phase 6: Observability Foundation - Context

**Gathered:** 2026-02-25
**Status:** Ready for planning

<domain>
## Phase Boundary

Cross-cutting observability infrastructure: Prometheus metrics registry with cardinality guardrails, structured logging with correlation, /metrics endpoint, and health probes. This is the foundation that all subsequent v1.1 phases instrument against. No runtime behavior (time wheel, dispatch, DAG) — only the observability scaffolding they will use.

</domain>

<decisions>
## Implementation Decisions

### Metric naming conventions
- Namespace prefix: `te_` for all metrics (e.g. `te_job_latency_seconds`)
- Strict Prometheus suffixes: `_total` for counters, `_seconds` for durations, `_bytes` for sizes
- `tenant_id` as the universal label on every metric; component-specific labels (schedule_id, partition_id, etc.) added per-metric as needed
- Custom scheduler-tuned histogram buckets for latency: 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60 seconds

### Log format and correlation
- JSON structured logging (one JSON object per line)
- Six standard fields on all hot-path log lines: `tenant_id`, `schedule_id`, `job_id`, `run_id`, `component`, `partition_id`
- Correlation propagated via `context.Context` with logger extraction (`log.FromContext(ctx)` pattern)
- Hot-path operations (tick, dispatch, materialize) at DEBUG level; cold-path (lease changes, recovery, startup) at INFO; errors always logged

### Endpoint exposure
- Separate ops HTTP server on port :9090 (configurable)
- Serves `/metrics` (Prometheus scrape), `/healthz` (liveness), `/readyz` (readiness)
- No authentication on metrics endpoint — access controlled via network policy/firewall

### Allowlist management
- Label allowlist defined as a Go code constant (changes require code change + deploy)
- Global allowlist — one master list of all valid label names, any metric can use any subset
- Panic at startup if a metric registration uses a label not on the allowlist
- Registry wrapper also enforces `te_` prefix on metric names — catches naming mistakes at init time

### Claude's Discretion
- Specific structured logging library choice (slog, zerolog, zap — pick what fits)
- Exact health/readiness check implementation (what constitutes "ready")
- Internal metrics registry wrapper API design
- Default label allowlist contents beyond tenant_id

</decisions>

<specifics>
## Specific Ideas

- This is a Go project — use idiomatic Go patterns (context.Context, struct embedding, etc.)
- Metrics port convention matches Prometheus default (9090)
- Panic-on-bad-labels approach ensures CI catches issues before production

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 06-observability-foundation*
*Context gathered: 2026-02-25*
