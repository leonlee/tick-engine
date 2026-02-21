-- +goose Up
CREATE TABLE schedule_definitions (
    schedule_id        TEXT         NOT NULL PRIMARY KEY,
    tenant_id          TEXT         NOT NULL REFERENCES tenants(tenant_id),
    version            BIGINT       NOT NULL DEFAULT 1,
    type               TEXT         NOT NULL,  -- one_time, cron, interval
    cron_expr          TEXT,
    interval_ms        BIGINT,
    timezone           TEXT         NOT NULL DEFAULT 'UTC',
    start_at           TIMESTAMPTZ,
    end_at             TIMESTAMPTZ,
    misfire_policy     TEXT         NOT NULL DEFAULT 'skip',  -- skip, fire_now, catch_up, next_only, clamp
    grace_window_ms    BIGINT       NOT NULL DEFAULT 60000,
    max_catchup        INT          NOT NULL DEFAULT 10,
    payload_template   JSONB,
    handler_ref        TEXT         NOT NULL,
    idempotency_key_tpl TEXT,
    timeout_ms         BIGINT       NOT NULL DEFAULT 30000,
    retry_config       JSONB,       -- {max_attempts, backoff_type, base_delay_ms, max_delay_ms, jitter, retry_window_ms}
    metadata           JSONB,
    deleted_at         TIMESTAMPTZ,  -- soft delete
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- +goose Down
DROP TABLE IF EXISTS schedule_definitions;
