-- +goose Up
CREATE TABLE schedule_states (
    schedule_id            TEXT         NOT NULL PRIMARY KEY REFERENCES schedule_definitions(schedule_id),
    tenant_id              TEXT         NOT NULL REFERENCES tenants(tenant_id),
    state                  TEXT         NOT NULL DEFAULT 'active',  -- active, paused, disabled, deleted
    last_fire_time         TIMESTAMPTZ,
    next_fire_time         TIMESTAMPTZ,
    last_materialized_time TIMESTAMPTZ,
    pause_reason           TEXT,
    version                BIGINT       NOT NULL DEFAULT 1,
    deleted_at             TIMESTAMPTZ,  -- soft delete (mirrors schedule_definitions)
    created_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- +goose Down
DROP TABLE IF EXISTS schedule_states;
