-- +goose Up

-- Add application-level partition_id to core tables.
-- These 256 application partitions are for lease ownership (distinct from
-- the 16 PostgreSQL hash partitions on jobs/runs for query performance).

ALTER TABLE schedule_definitions ADD COLUMN partition_id INT NOT NULL DEFAULT 0;
ALTER TABLE schedule_states      ADD COLUMN partition_id INT NOT NULL DEFAULT 0;
ALTER TABLE occurrences          ADD COLUMN partition_id INT NOT NULL DEFAULT 0;
ALTER TABLE jobs                 ADD COLUMN partition_id INT NOT NULL DEFAULT 0;
ALTER TABLE runs                 ADD COLUMN partition_id INT NOT NULL DEFAULT 0;

-- Indexes for efficient "all rows in my partitions" queries.
CREATE INDEX idx_schedule_definitions_partition ON schedule_definitions (partition_id);
CREATE INDEX idx_schedule_states_partition      ON schedule_states (partition_id);
CREATE INDEX idx_occurrences_partition          ON occurrences (partition_id);
CREATE INDEX idx_jobs_partition                 ON jobs (partition_id);
CREATE INDEX idx_runs_partition                 ON runs (partition_id);

-- +goose Down
DROP INDEX IF EXISTS idx_runs_partition;
DROP INDEX IF EXISTS idx_jobs_partition;
DROP INDEX IF EXISTS idx_occurrences_partition;
DROP INDEX IF EXISTS idx_schedule_states_partition;
DROP INDEX IF EXISTS idx_schedule_definitions_partition;

ALTER TABLE runs                 DROP COLUMN IF EXISTS partition_id;
ALTER TABLE jobs                 DROP COLUMN IF EXISTS partition_id;
ALTER TABLE occurrences          DROP COLUMN IF EXISTS partition_id;
ALTER TABLE schedule_states      DROP COLUMN IF EXISTS partition_id;
ALTER TABLE schedule_definitions DROP COLUMN IF EXISTS partition_id;
