package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
)

func TestLogFromContextDefault(t *testing.T) {
	// Empty context should return slog.Default().
	ctx := context.Background()
	logger := LogFromContext(ctx)
	if logger != slog.Default() {
		t.Error("LogFromContext on empty context should return slog.Default()")
	}
}

func TestLogFromContextStored(t *testing.T) {
	ctx := context.Background()
	custom := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	ctx = WithLogger(ctx, custom)

	got := LogFromContext(ctx)
	if got != custom {
		t.Error("LogFromContext should return the stored logger instance")
	}
}

func TestWithCorrelation(t *testing.T) {
	var buf bytes.Buffer
	handler := slog.NewJSONHandler(&buf, nil)
	logger := slog.New(handler)

	ctx := context.Background()
	ctx = WithLogger(ctx, logger)

	// Enrich with tenant_id and schedule_id.
	ctx = WithCorrelation(ctx,
		slog.String("tenant_id", "tenant-abc"),
		slog.String("schedule_id", "sched-123"),
	)

	// Log a message using the enriched logger.
	enriched := LogFromContext(ctx)
	enriched.Info("test message")

	// Parse JSON output and assert fields are present.
	var logEntry map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &logEntry); err != nil {
		t.Fatalf("failed to parse log output: %v\nraw: %s", err, buf.String())
	}

	if logEntry["tenant_id"] != "tenant-abc" {
		t.Errorf("tenant_id = %v, want tenant-abc", logEntry["tenant_id"])
	}
	if logEntry["schedule_id"] != "sched-123" {
		t.Errorf("schedule_id = %v, want sched-123", logEntry["schedule_id"])
	}
}

func TestWithCorrelationChained(t *testing.T) {
	var buf bytes.Buffer
	handler := slog.NewJSONHandler(&buf, nil)
	logger := slog.New(handler)

	ctx := context.Background()
	ctx = WithLogger(ctx, logger)

	// First enrichment: tenant_id.
	ctx = WithCorrelation(ctx, slog.String("tenant_id", "tenant-xyz"))

	// Second enrichment: job_id.
	ctx = WithCorrelation(ctx, slog.String("job_id", "job-456"))

	// Log a message.
	enriched := LogFromContext(ctx)
	enriched.Info("chained test")

	// Parse and verify both fields are present.
	var logEntry map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &logEntry); err != nil {
		t.Fatalf("failed to parse log output: %v\nraw: %s", err, buf.String())
	}

	if logEntry["tenant_id"] != "tenant-xyz" {
		t.Errorf("tenant_id = %v, want tenant-xyz", logEntry["tenant_id"])
	}
	if logEntry["job_id"] != "job-456" {
		t.Errorf("job_id = %v, want job-456", logEntry["job_id"])
	}
}
