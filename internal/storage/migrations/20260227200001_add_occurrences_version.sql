-- +goose Up
ALTER TABLE occurrences ADD COLUMN version INT NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE occurrences DROP COLUMN IF EXISTS version;
