-- +goose Up
CREATE TABLE occurrences (
    occurrence_id   TEXT         NOT NULL PRIMARY KEY,
    schedule_id     TEXT         NOT NULL REFERENCES schedule_definitions(schedule_id),
    tenant_id       TEXT         NOT NULL REFERENCES tenants(tenant_id),
    scheduled_time  TIMESTAMPTZ  NOT NULL,
    generation      INT          NOT NULL DEFAULT 1,
    state           TEXT         NOT NULL DEFAULT 'pending',  -- pending, fired, skipped_misfire, caught_up, clamped
    dedupe_key      TEXT         NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- +goose Down
DROP TABLE IF EXISTS occurrences;
