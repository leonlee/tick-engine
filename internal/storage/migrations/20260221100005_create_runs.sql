-- +goose Up
CREATE TABLE runs (
    run_id         TEXT         NOT NULL,
    job_id         TEXT         NOT NULL,
    schedule_id    TEXT         NOT NULL,  -- needed for partition routing and FK to jobs
    tenant_id      TEXT         NOT NULL REFERENCES tenants(tenant_id),
    attempt        INT          NOT NULL DEFAULT 1,
    state          TEXT         NOT NULL DEFAULT 'started',  -- started, completed, timed_out, aborted
    started_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    ended_at       TIMESTAMPTZ,
    result_code    TEXT,
    error          TEXT,
    retry_at       TIMESTAMPTZ,
    version        BIGINT       NOT NULL DEFAULT 1,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, schedule_id),
    FOREIGN KEY (job_id, schedule_id) REFERENCES jobs(job_id, schedule_id)
) PARTITION BY HASH (schedule_id);

-- Generate 16 hash partitions
CREATE TABLE runs_p00 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 0);
CREATE TABLE runs_p01 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 1);
CREATE TABLE runs_p02 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 2);
CREATE TABLE runs_p03 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 3);
CREATE TABLE runs_p04 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 4);
CREATE TABLE runs_p05 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 5);
CREATE TABLE runs_p06 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 6);
CREATE TABLE runs_p07 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 7);
CREATE TABLE runs_p08 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 8);
CREATE TABLE runs_p09 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 9);
CREATE TABLE runs_p10 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 10);
CREATE TABLE runs_p11 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 11);
CREATE TABLE runs_p12 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 12);
CREATE TABLE runs_p13 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 13);
CREATE TABLE runs_p14 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 14);
CREATE TABLE runs_p15 PARTITION OF runs FOR VALUES WITH (modulus 16, remainder 15);

-- +goose Down
DROP TABLE IF EXISTS runs_p15;
DROP TABLE IF EXISTS runs_p14;
DROP TABLE IF EXISTS runs_p13;
DROP TABLE IF EXISTS runs_p12;
DROP TABLE IF EXISTS runs_p11;
DROP TABLE IF EXISTS runs_p10;
DROP TABLE IF EXISTS runs_p09;
DROP TABLE IF EXISTS runs_p08;
DROP TABLE IF EXISTS runs_p07;
DROP TABLE IF EXISTS runs_p06;
DROP TABLE IF EXISTS runs_p05;
DROP TABLE IF EXISTS runs_p04;
DROP TABLE IF EXISTS runs_p03;
DROP TABLE IF EXISTS runs_p02;
DROP TABLE IF EXISTS runs_p01;
DROP TABLE IF EXISTS runs_p00;
DROP TABLE IF EXISTS runs;
