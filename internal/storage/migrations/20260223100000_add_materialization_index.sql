-- +goose Up
CREATE INDEX idx_schedule_states_partition_due
    ON schedule_states (partition_id, next_fire_time)
    WHERE state = 'active' AND deleted_at IS NULL;

-- +goose Down
DROP INDEX IF EXISTS idx_schedule_states_partition_due;
