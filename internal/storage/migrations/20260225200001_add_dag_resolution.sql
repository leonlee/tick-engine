-- +goose Up
-- +goose StatementBegin

-- New job_dependencies table: per-edge gate configuration.
-- Each row represents one upstream->downstream dependency edge.
CREATE TABLE job_dependencies (
    id                     BIGSERIAL PRIMARY KEY,
    downstream_job_id      TEXT NOT NULL,
    downstream_schedule_id TEXT NOT NULL,
    upstream_job_id        TEXT NOT NULL,
    upstream_schedule_id   TEXT NOT NULL,
    gate_mode              TEXT NOT NULL DEFAULT 'all',
    threshold_count        INT,
    resolved               BOOLEAN NOT NULL DEFAULT FALSE,
    upstream_status        TEXT,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index for completion hook: find downstream edges given upstream job.
CREATE INDEX idx_job_deps_upstream ON job_dependencies (upstream_job_id, upstream_schedule_id);

-- Index for resolution: find all edges for a given downstream job.
CREATE INDEX idx_job_deps_downstream ON job_dependencies (downstream_job_id, downstream_schedule_id);

-- Add dep_timeout_ms column to jobs table for per-job timeout override.
ALTER TABLE jobs ADD COLUMN dep_timeout_ms BIGINT;

-- Add dep_metadata column to jobs table for upstream failure details (JSONB).
ALTER TABLE jobs ADD COLUMN dep_metadata JSONB;

-- Partial index for timeout sweep: quickly find pending_deps jobs.
CREATE INDEX idx_jobs_pending_deps ON jobs (created_at)
    WHERE state = 'pending_deps';

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS idx_jobs_pending_deps;
ALTER TABLE jobs DROP COLUMN IF EXISTS dep_metadata;
ALTER TABLE jobs DROP COLUMN IF EXISTS dep_timeout_ms;
DROP INDEX IF EXISTS idx_job_deps_downstream;
DROP INDEX IF EXISTS idx_job_deps_upstream;
DROP TABLE IF EXISTS job_dependencies;
-- +goose StatementEnd
