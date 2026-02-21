-- +goose Up
CREATE TABLE audit_log (
    audit_id     TEXT         NOT NULL PRIMARY KEY,
    tenant_id    TEXT         NOT NULL REFERENCES tenants(tenant_id),
    entity_type  TEXT         NOT NULL,  -- tenant, schedule, job, run, lease
    entity_id    TEXT         NOT NULL,
    action       TEXT         NOT NULL,  -- created, updated, deleted, paused, resumed, state_changed
    old_state    TEXT,
    new_state    TEXT,
    actor        TEXT         NOT NULL DEFAULT 'system',
    metadata     JSONB,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Enforce immutability via triggers
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION prevent_audit_modification()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is immutable: % operations are not permitted', TG_OP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER audit_log_no_update
    BEFORE UPDATE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

CREATE TRIGGER audit_log_no_delete
    BEFORE DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

-- +goose Down
DROP TRIGGER IF EXISTS audit_log_no_delete ON audit_log;
DROP TRIGGER IF EXISTS audit_log_no_update ON audit_log;
DROP FUNCTION IF EXISTS prevent_audit_modification();
DROP TABLE IF EXISTS audit_log;
