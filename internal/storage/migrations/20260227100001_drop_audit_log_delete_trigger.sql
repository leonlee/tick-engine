-- +goose Up
-- Drop the DELETE trigger to allow retention reaper to purge old audit entries.
-- The UPDATE trigger (audit_log_no_update) is preserved to maintain immutability.
DROP TRIGGER IF EXISTS audit_log_no_delete ON audit_log;

-- +goose Down
-- Restore the DELETE trigger.
CREATE TRIGGER audit_log_no_delete
    BEFORE DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();
