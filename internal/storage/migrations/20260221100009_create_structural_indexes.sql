-- +goose Up

-- tenants indexes
CREATE INDEX idx_tenants_state ON tenants (state);

-- schedule_definitions indexes
CREATE INDEX idx_schedule_definitions_tenant_id ON schedule_definitions (tenant_id);
CREATE UNIQUE INDEX idx_schedule_definitions_tenant_handler_active
    ON schedule_definitions (tenant_id, handler_ref)
    WHERE deleted_at IS NULL;
CREATE INDEX idx_schedule_definitions_deleted_at ON schedule_definitions (deleted_at);

-- schedule_states indexes
CREATE INDEX idx_schedule_states_tenant_state ON schedule_states (tenant_id, state);
CREATE INDEX idx_schedule_states_tenant_next_fire ON schedule_states (tenant_id, next_fire_time);
CREATE INDEX idx_schedule_states_deleted_at ON schedule_states (deleted_at);

-- occurrences indexes
CREATE INDEX idx_occurrences_schedule_time ON occurrences (schedule_id, scheduled_time);
CREATE INDEX idx_occurrences_tenant_time ON occurrences (tenant_id, scheduled_time);

-- jobs indexes (applied to each partition automatically)
CREATE UNIQUE INDEX idx_jobs_idempotency ON jobs (idempotency_key, schedule_id);
CREATE INDEX idx_jobs_tenant_state_time ON jobs (tenant_id, state, scheduled_time);

-- runs indexes (applied to each partition automatically)
CREATE INDEX idx_runs_job_schedule_attempt ON runs (job_id, schedule_id, attempt);
CREATE INDEX idx_runs_tenant_retry ON runs (tenant_id, retry_at);

-- leases indexes
CREATE INDEX idx_leases_holder_expires ON leases (holder, expires_at);
CREATE INDEX idx_leases_expires ON leases (expires_at);

-- dead_letters indexes
CREATE INDEX idx_dead_letters_tenant_created ON dead_letters (tenant_id, created_at);
CREATE INDEX idx_dead_letters_job_schedule ON dead_letters (job_id, schedule_id);

-- audit_log indexes
CREATE INDEX idx_audit_log_tenant_entity ON audit_log (tenant_id, entity_type, entity_id);
CREATE INDEX idx_audit_log_tenant_created ON audit_log (tenant_id, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_audit_log_tenant_created;
DROP INDEX IF EXISTS idx_audit_log_tenant_entity;
DROP INDEX IF EXISTS idx_dead_letters_job_schedule;
DROP INDEX IF EXISTS idx_dead_letters_tenant_created;
DROP INDEX IF EXISTS idx_leases_expires;
DROP INDEX IF EXISTS idx_leases_holder_expires;
DROP INDEX IF EXISTS idx_runs_tenant_retry;
DROP INDEX IF EXISTS idx_runs_job_schedule_attempt;
DROP INDEX IF EXISTS idx_jobs_tenant_state_time;
DROP INDEX IF EXISTS idx_jobs_idempotency;
DROP INDEX IF EXISTS idx_occurrences_tenant_time;
DROP INDEX IF EXISTS idx_occurrences_schedule_time;
DROP INDEX IF EXISTS idx_schedule_states_deleted_at;
DROP INDEX IF EXISTS idx_schedule_states_tenant_next_fire;
DROP INDEX IF EXISTS idx_schedule_states_tenant_state;
DROP INDEX IF EXISTS idx_schedule_definitions_deleted_at;
DROP INDEX IF EXISTS idx_schedule_definitions_tenant_handler_active;
DROP INDEX IF EXISTS idx_schedule_definitions_tenant_id;
DROP INDEX IF EXISTS idx_tenants_state;
