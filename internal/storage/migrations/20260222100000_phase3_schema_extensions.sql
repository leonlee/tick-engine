-- +goose Up

-- Add DAG dependency and label columns to schedule_definitions
ALTER TABLE schedule_definitions ADD COLUMN depends_on JSONB DEFAULT '[]';
ALTER TABLE schedule_definitions ADD COLUMN labels JSONB DEFAULT '{}';

-- Add audit enrichment columns to audit_log
ALTER TABLE audit_log ADD COLUMN source_ip TEXT;
ALTER TABLE audit_log ADD COLUMN request_id TEXT;
ALTER TABLE audit_log ADD COLUMN old_value JSONB;
ALTER TABLE audit_log ADD COLUMN new_value JSONB;

-- Create idempotency keys table for creation deduplication
CREATE TABLE idempotency_keys (
    key         TEXT         NOT NULL PRIMARY KEY,
    tenant_id   TEXT         NOT NULL REFERENCES tenants(tenant_id),
    response    JSONB        NOT NULL,
    status_code INT          NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys (expires_at);
CREATE INDEX idx_audit_log_tenant_action ON audit_log (tenant_id, action, created_at);

-- +goose Down

DROP INDEX IF EXISTS idx_audit_log_tenant_action;
DROP INDEX IF EXISTS idx_idempotency_keys_expires;
DROP TABLE IF EXISTS idempotency_keys;

ALTER TABLE audit_log DROP COLUMN IF EXISTS new_value;
ALTER TABLE audit_log DROP COLUMN IF EXISTS old_value;
ALTER TABLE audit_log DROP COLUMN IF EXISTS request_id;
ALTER TABLE audit_log DROP COLUMN IF EXISTS source_ip;

ALTER TABLE schedule_definitions DROP COLUMN IF EXISTS labels;
ALTER TABLE schedule_definitions DROP COLUMN IF EXISTS depends_on;
