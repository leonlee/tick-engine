-- +goose Up
CREATE TABLE tenants (
    tenant_id    TEXT         NOT NULL PRIMARY KEY,
    name         TEXT         NOT NULL,
    state        TEXT         NOT NULL DEFAULT 'active',  -- active, suspended, deactivated
    config       JSONB,       -- tenant-level config (quotas, policies)
    version      BIGINT       NOT NULL DEFAULT 1,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- +goose Down
DROP TABLE IF EXISTS tenants;
