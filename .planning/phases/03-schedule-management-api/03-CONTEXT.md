# Phase 3: Schedule Management API - Context

**Gathered:** 2026-02-22
**Status:** Ready for planning

<domain>
## Phase Boundary

REST API for schedule CRUD (cron, one-time, interval), tenant isolation, per-tenant quotas, DAG cycle validation at creation time, and immutable audit logging. Occurrence materialization, job execution, and WebSocket transport are separate phases.

</domain>

<decisions>
## Implementation Decisions

### API surface design
- Tenant identification via `X-Tenant-ID` request header (not URL path)
- URL path-prefix versioning: `/v1/schedules`, `/v1/audit`, etc.
- HTTP framework: `net/http` + `chi` router
- Pagination: offset/limit (`?offset=20&limit=10`) across all list endpoints
- Response format: JSON envelope pattern `{"data": {...}, "meta": {...}}`
- JSON only (`application/json`) for all request/response bodies
- ULIDs used directly as external IDs (no prefix wrapping)
- State transitions via action endpoints: `POST /v1/schedules/{id}/pause`, `/resume`
- Request IDs: accept client `X-Request-ID` header, server generates if missing
- Idempotency-Key header supported for schedule creation (client retries return original response)

### Schedule definition model
- Separate creation endpoints per type: `POST /v1/schedules/cron`, `/v1/schedules/interval`, `/v1/schedules/one-time`
- Read/update/delete on unified path: `GET/PATCH/DELETE /v1/schedules/{id}`
- Timezone is a required field on every schedule (IANA timezone string, e.g., "America/Chicago")
- DAG dependencies declared inline: `{"depends_on": ["schedule_id_1", "schedule_id_2"]}`
- Labels map for arbitrary user metadata: `{"labels": {"env": "prod", "team": "billing"}}`
- Interval schedules require explicit `start_at` field (no implicit "now" default)
- Optional `end_at` field on all schedule types for expiration
- Payload is an opaque JSON blob passed through to executors: `{"payload": {...}}`
- Misfire policy is per-schedule and required at creation time
- Retry/timeout config defined on the schedule: `max_retries`, `timeout`, `backoff`
- One-time schedules auto-archive to "archived" status after firing (excluded from active queries by default)
- Batch endpoints supported: `POST /v1/schedules/batch` for bulk create/delete (all-or-nothing transactional)
- Cron creation response includes next N computed fire times for verification

### Error & quota feedback
- Error responses follow RFC 7807 Problem Details format
- Validation errors include field-level detail: `{"errors": [{"field": "cron_expr", "message": "..."}]}`
- Quota info in response headers on every request: `X-Quota-Limit`, `X-Quota-Remaining`, `X-Quota-Reset`
- Dedicated quota introspection endpoint: `GET /v1/quotas`
- Cross-tenant access returns 404 Not Found (no information leak)
- QPS rate limiting uses token bucket algorithm
- 429 responses always include `Retry-After` header
- DAG cycle detection errors include the specific cycle path: "Cycle detected: A -> B -> C -> A"
- Batch operations are all-or-nothing (entire batch fails if any item fails)

### Audit log exposure
- Dedicated endpoint with filters: `GET /v1/audit?schedule_id=X&action=create&from=...&to=...`
- Full before/after diff stored on each entry (previous state + new state for updates)
- Actor field on every entry (API key ID, user ID, or "system")
- System-initiated changes logged with `actor="system"` (e.g., auto-archive)
- Source IP and request_id included on each audit entry
- Pagination: offset/limit (consistent with other endpoints)
- Retention: global default with per-tenant override capability
- Immutable during retention window, auto-purged after retention period expires

### Claude's Discretion
- Exact chi middleware stack ordering
- Database query optimization and indexing strategy
- Internal error handling and logging patterns
- Exact quota enforcement implementation details (token bucket internals)
- Audit log cleanup/purge job implementation
- Request validation library choice
- Test structure and organization

</decisions>

<specifics>
## Specific Ideas

- Cron creation should return next fire times so users can verify their expression is correct before it starts firing
- 404 for cross-tenant access (not 403) to prevent tenant enumeration
- Token bucket for rate limiting to allow controlled bursts
- All-or-nothing batch semantics for safety
- Auto-archive one-time schedules to keep active queries clean while preserving history

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 03-schedule-management-api*
*Context gathered: 2026-02-22*
