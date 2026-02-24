-- +goose Up

-- Add heartbeat tracking to jobs table for timeout detection
ALTER TABLE jobs ADD COLUMN last_heartbeat_at TIMESTAMPTZ;

-- Add handler_ref denormalized from schedule_definitions for fast Dispatcher lookup
ALTER TABLE jobs ADD COLUMN handler_ref TEXT NOT NULL DEFAULT '';

-- Partial index for recovery scan: find running jobs with stale heartbeats by partition
CREATE INDEX idx_jobs_partition_state_heartbeat
    ON jobs (partition_id, state, last_heartbeat_at)
    WHERE state = 'running';

-- Partial index for queued job recovery: find queued jobs on specific partitions
CREATE INDEX idx_jobs_partition_queued
    ON jobs (partition_id, scheduled_time)
    WHERE state = 'queued';

-- Partial index for tenant concurrency counting
CREATE INDEX idx_jobs_tenant_running
    ON jobs (tenant_id)
    WHERE state = 'running';

-- Extend dead_letters for replay support
ALTER TABLE dead_letters ADD COLUMN replay_of TEXT;

-- Add retention expiry to dead_letters for cleanup
ALTER TABLE dead_letters ADD COLUMN expires_at TIMESTAMPTZ;

-- Index for retention cleanup queries
CREATE INDEX idx_dead_letters_expires
    ON dead_letters (expires_at)
    WHERE expires_at IS NOT NULL;

-- +goose Down

DROP INDEX IF EXISTS idx_dead_letters_expires;
ALTER TABLE dead_letters DROP COLUMN IF EXISTS expires_at;
ALTER TABLE dead_letters DROP COLUMN IF EXISTS replay_of;
DROP INDEX IF EXISTS idx_jobs_tenant_running;
DROP INDEX IF EXISTS idx_jobs_partition_queued;
DROP INDEX IF EXISTS idx_jobs_partition_state_heartbeat;
ALTER TABLE jobs DROP COLUMN IF EXISTS handler_ref;
ALTER TABLE jobs DROP COLUMN IF EXISTS last_heartbeat_at;
