# Phase 4: Occurrence Materialization - Context

**Gathered:** 2026-02-23
**Status:** Ready for planning

<domain>
## Phase Boundary

The scheduler loop materializes occurrences from schedule definitions and creates jobs. It handles timezone-aware evaluation, DST transitions, misfire policies for missed occurrences, and idempotency to prevent duplicate job creation. This phase does NOT cover job execution, retry logic, or dead-letter handling (Phase 5), nor time wheel optimization (Phase 6).

</domain>

<decisions>
## Implementation Decisions

### Misfire policy behavior
- Default misfire policy: `fire_now` — fire the missed occurrence immediately
- Default grace window: 60 seconds — occurrences within 60s of their fire time are considered "on time"
- `skip`: Discard the missed occurrence, wait for next scheduled time
- `fire_now`: Fire the missed occurrence immediately
- `catch_up`: Fire ALL missed occurrences in rapid sequence back-to-back (no pacing — downstream execution handles throttling)
- `next_only`: Skip the missed occurrence, ensure next fires on time
- `clamp`: Coalesce all missed occurrences into exactly ONE immediate firing (bounded catch-up, prevents thundering herd)
- Grace window and misfire policy are per-schedule configurable with the above defaults

### DST transition rules
- Spring-forward (gap): Occurrences scheduled during a non-existent time fire at the first valid instant after the gap (e.g., 2:30 AM → fires at 3:00 AM)
- Fall-back (overlap): Fire once at the first occurrence only (before clocks fall back); the second pass of the ambiguous hour is ignored
- Interval schedules use wall-clock time — "every 30 minutes" means 30 minutes of wall-clock time, not absolute elapsed seconds
- Every schedule MUST specify an explicit timezone (e.g., America/New_York) — no default to UTC or server timezone

### Catch-up and recovery
- Discovery: Scan from each schedule's last_fire_time (checkpoint) to now — compute all occurrences in that window
- Maximum catch-up window: Configurable, default ~24 hours — missed occurrences older than the window are silently dropped
- Processing order: Chronological across all schedules — earliest misses materialized first regardless of which schedule
- Every misfire decision is logged as a structured log entry: schedule_id, missed_time, policy_applied, action_taken

### Schedule type nuances
- One-time schedules: After firing, transition to "completed" state — record stays for audit/history, never fires again
- Interval schedules: Fixed-rate — interval measured from scheduled fire time, not job completion (fire at :00, :05, :10 regardless of execution duration)
- Cron/interval schedules support optional `ends_at` timestamp — no more occurrences materialized after that time, schedule transitions to completed
- Pause/resume: Intentional pause gap is NOT treated as downtime — on resume, set next_fire_time to next occurrence after NOW (no misfire processing for pause period)

### Claude's Discretion
- Idempotency key format and generation strategy
- Materialization loop cadence and batch sizing
- Partition processing internals (ordering, concurrency)
- Internal state machine transitions for occurrences
- Exact structured log field names and format

</decisions>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 04-occurrence-materialization*
*Context gathered: 2026-02-23*
