-- +goose Up
-- Add 'skipped' as a valid job state.
-- The jobs.state column uses TEXT with application-level FSM enforcement
-- (domain.JobTransitions), so no schema change is needed. This migration
-- serves as a documentation marker for the new state value.
--
-- skipped: terminal state reached when a dispatch-time DB re-check finds
-- the schedule is no longer active (paused/cancelled after promotion into
-- the memory wheel). Per CONTEXT.md: "Skipped is final: resuming a paused
-- schedule does not re-evaluate previously skipped jobs."
--
-- Valid transition: queued -> skipped
-- No outgoing transitions (terminal).
COMMENT ON TABLE jobs IS 'Valid states: queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered, skipped';

-- +goose Down
COMMENT ON TABLE jobs IS NULL;
