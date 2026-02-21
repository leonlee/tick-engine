-- +goose Up
CREATE TABLE dead_letters (
    dead_letter_id TEXT         NOT NULL PRIMARY KEY,
    tenant_id      TEXT         NOT NULL REFERENCES tenants(tenant_id),
    job_id         TEXT         NOT NULL,
    schedule_id    TEXT         NOT NULL,  -- for joining back to jobs (no FK: non-partitioned -> partitioned)
    final_error    TEXT,
    final_state    TEXT         NOT NULL,
    attempt_count  INT          NOT NULL,
    metadata       JSONB,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- +goose Down
DROP TABLE IF EXISTS dead_letters;
