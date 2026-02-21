-- +goose Up
CREATE TABLE leases (
    lease_id       TEXT         NOT NULL PRIMARY KEY,
    resource_type  TEXT         NOT NULL,  -- partition, job
    resource_id    TEXT         NOT NULL,
    holder         TEXT         NOT NULL,
    state          TEXT         NOT NULL DEFAULT 'acquired',  -- acquired, active, released, expired, fenced
    fencing_token  BIGINT       NOT NULL DEFAULT 1,
    expires_at     TIMESTAMPTZ  NOT NULL,
    renewed_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    version        BIGINT       NOT NULL DEFAULT 1,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (resource_type, resource_id)
);

-- +goose Down
DROP TABLE IF EXISTS leases;
