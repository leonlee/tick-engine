-- +goose Up
CREATE TABLE jobs (
    job_id          TEXT         NOT NULL,
    tenant_id       TEXT         NOT NULL REFERENCES tenants(tenant_id),
    schedule_id     TEXT         NOT NULL REFERENCES schedule_definitions(schedule_id),
    occurrence_id   TEXT         NOT NULL,
    scheduled_time  TIMESTAMPTZ  NOT NULL,
    priority        INT          NOT NULL DEFAULT 0,
    partition_key   TEXT         NOT NULL DEFAULT '',
    state           TEXT         NOT NULL DEFAULT 'queued',  -- queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered
    payload         JSONB,
    timeout_ms      BIGINT       NOT NULL DEFAULT 30000,
    idempotency_key TEXT         NOT NULL,
    version         BIGINT       NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_id, schedule_id)  -- partition key must be in PK
) PARTITION BY HASH (schedule_id);

-- Generate 16 hash partitions
CREATE TABLE jobs_p00 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 0);
CREATE TABLE jobs_p01 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 1);
CREATE TABLE jobs_p02 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 2);
CREATE TABLE jobs_p03 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 3);
CREATE TABLE jobs_p04 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 4);
CREATE TABLE jobs_p05 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 5);
CREATE TABLE jobs_p06 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 6);
CREATE TABLE jobs_p07 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 7);
CREATE TABLE jobs_p08 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 8);
CREATE TABLE jobs_p09 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 9);
CREATE TABLE jobs_p10 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 10);
CREATE TABLE jobs_p11 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 11);
CREATE TABLE jobs_p12 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 12);
CREATE TABLE jobs_p13 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 13);
CREATE TABLE jobs_p14 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 14);
CREATE TABLE jobs_p15 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 15);

-- +goose Down
DROP TABLE IF EXISTS jobs_p15;
DROP TABLE IF EXISTS jobs_p14;
DROP TABLE IF EXISTS jobs_p13;
DROP TABLE IF EXISTS jobs_p12;
DROP TABLE IF EXISTS jobs_p11;
DROP TABLE IF EXISTS jobs_p10;
DROP TABLE IF EXISTS jobs_p09;
DROP TABLE IF EXISTS jobs_p08;
DROP TABLE IF EXISTS jobs_p07;
DROP TABLE IF EXISTS jobs_p06;
DROP TABLE IF EXISTS jobs_p05;
DROP TABLE IF EXISTS jobs_p04;
DROP TABLE IF EXISTS jobs_p03;
DROP TABLE IF EXISTS jobs_p02;
DROP TABLE IF EXISTS jobs_p01;
DROP TABLE IF EXISTS jobs_p00;
DROP TABLE IF EXISTS jobs;
