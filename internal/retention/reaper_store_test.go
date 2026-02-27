package retention_test

import (
	"os"
	"testing"
	"time"

	"github.com/tickengine/tick-engine/internal/config"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/retention"
)

// TestPgReaperStore_Interface is a compile-time check that *PgReaperStore
// satisfies the ReaperStore interface.
func TestPgReaperStore_Interface(t *testing.T) {
	var _ retention.ReaperStore = (*retention.PgReaperStore)(nil)
}

// TestRetentionConfig_Defaults verifies that loading a minimal config
// applies the correct retention defaults.
func TestRetentionConfig_Defaults(t *testing.T) {
	// Use env-only config with required DB URL.
	t.Setenv("TICK_DB_URL", "postgres://localhost/testdb")

	cfg, err := config.Load(config.DefaultConfigPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	checks := []struct {
		name string
		got  interface{}
		want interface{}
	}{
		{"PurgeInterval", cfg.Retention.PurgeInterval, 1 * time.Hour},
		{"BatchSize", cfg.Retention.BatchSize, 1000},
		{"MaxBatchesPerCycle", cfg.Retention.MaxBatchesPerCycle, 50},
		{"BatchSleepMs", cfg.Retention.BatchSleepMs, 100},
		{"JobTTL", cfg.Retention.JobTTL, 720 * time.Hour},
		{"DeadLetterTTL", cfg.Retention.DeadLetterTTL, 2160 * time.Hour},
		{"AuditLogTTL", cfg.Retention.AuditLogTTL, 8760 * time.Hour},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("Retention.%s = %v, want %v", c.name, c.got, c.want)
		}
	}
}

// TestRetentionConfig_TTLZeroDisables verifies that setting a TTL to 0 via
// env var means "disabled" (no validation error, value stays 0).
func TestRetentionConfig_TTLZeroDisables(t *testing.T) {
	dir := t.TempDir()
	tomlPath := dir + "/config.toml"
	// Setting purge_interval signals that retention IS configured.
	// TTL=0 then means "disabled" for those entity types.
	content := `
[db]
url = "postgres://localhost/testdb"

[retention]
purge_interval = "1h"
job_ttl = "0s"
dead_letter_ttl = "0s"
audit_log_ttl = "0s"
`
	if err := os.WriteFile(tomlPath, []byte(content), 0644); err != nil {
		t.Fatalf("write temp TOML: %v", err)
	}

	cfg, err := config.Load(tomlPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Retention.JobTTL != 0 {
		t.Errorf("Retention.JobTTL = %v, want 0 (disabled)", cfg.Retention.JobTTL)
	}
	if cfg.Retention.DeadLetterTTL != 0 {
		t.Errorf("Retention.DeadLetterTTL = %v, want 0 (disabled)", cfg.Retention.DeadLetterTTL)
	}
	if cfg.Retention.AuditLogTTL != 0 {
		t.Errorf("Retention.AuditLogTTL = %v, want 0 (disabled)", cfg.Retention.AuditLogTTL)
	}
}

// TestRetentionMetricsRegister verifies that the retention metrics register
// without panic and that entity_type label works correctly.
func TestRetentionMetricsRegister(t *testing.T) {
	reg := observability.NewRegistry()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic during RegisterMetrics: %v", r)
		}
	}()

	observability.RegisterMetrics(reg)

	// Verify entity_type label is usable (in AllowedLabels).
	observability.RetentionRowsDeleted.WithLabelValues("jobs")
	observability.RetentionRowsDeleted.WithLabelValues("runs")
	observability.RetentionRowsDeleted.WithLabelValues("dead_letters")
	observability.RetentionRowsDeleted.WithLabelValues("audit_log")
	observability.RetentionRowsDeleted.WithLabelValues("job_dependencies")
}
