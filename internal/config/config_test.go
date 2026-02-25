package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// validTOML is a complete configuration file with all sections populated.
const validTOML = `
[db]
url = "postgres://user:pass@localhost:5432/tickdb?sslmode=disable"
max_conns = 20
min_conns = 3
lease_pool_url = "postgres://user:pass@localhost:5432/tickdb?sslmode=disable"
lease_max_conns = 4
lease_min_conns = 1
partition_count = 8

[lease]
ttl = "25s"
renew_interval = "8s"
stale_threshold = "50s"

[log]
level = "debug"
format = "text"

[scheduler]
scan_window = "3m"
promotion_window = "1m"
tick_size = "500ms"
batch_size = 50
max_inflight = 500
misfire_grace_ms = 30000
`

func writeTempTOML(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("write temp TOML: %v", err)
	}
	return path
}

func TestLoad_ValidTOML(t *testing.T) {
	path := writeTempTOML(t, validTOML)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%q) unexpected error: %v", path, err)
	}

	// DB section
	if cfg.DB.URL != "postgres://user:pass@localhost:5432/tickdb?sslmode=disable" {
		t.Errorf("DB.URL = %q, want postgres URL", cfg.DB.URL)
	}
	if cfg.DB.MaxConns != 20 {
		t.Errorf("DB.MaxConns = %d, want 20", cfg.DB.MaxConns)
	}
	if cfg.DB.MinConns != 3 {
		t.Errorf("DB.MinConns = %d, want 3", cfg.DB.MinConns)
	}
	if cfg.DB.LeaseMaxConns != 4 {
		t.Errorf("DB.LeaseMaxConns = %d, want 4", cfg.DB.LeaseMaxConns)
	}
	if cfg.DB.LeaseMinConns != 1 {
		t.Errorf("DB.LeaseMinConns = %d, want 1", cfg.DB.LeaseMinConns)
	}
	if cfg.DB.PartitionCount != 8 {
		t.Errorf("DB.PartitionCount = %d, want 8", cfg.DB.PartitionCount)
	}

	// Lease section
	if cfg.Lease.TTL != 25*time.Second {
		t.Errorf("Lease.TTL = %s, want 25s", cfg.Lease.TTL)
	}
	if cfg.Lease.RenewInterval != 8*time.Second {
		t.Errorf("Lease.RenewInterval = %s, want 8s", cfg.Lease.RenewInterval)
	}
	if cfg.Lease.StaleThreshold != 50*time.Second {
		t.Errorf("Lease.StaleThreshold = %s, want 50s", cfg.Lease.StaleThreshold)
	}

	// Log section
	if cfg.Log.Level != "debug" {
		t.Errorf("Log.Level = %q, want debug", cfg.Log.Level)
	}
	if cfg.Log.Format != "text" {
		t.Errorf("Log.Format = %q, want text", cfg.Log.Format)
	}

	// Scheduler section
	if cfg.Scheduler.ScanWindow != 3*time.Minute {
		t.Errorf("Scheduler.ScanWindow = %s, want 3m", cfg.Scheduler.ScanWindow)
	}
	if cfg.Scheduler.PromotionWindow != 1*time.Minute {
		t.Errorf("Scheduler.PromotionWindow = %s, want 1m", cfg.Scheduler.PromotionWindow)
	}
	if cfg.Scheduler.TickSize != 500*time.Millisecond {
		t.Errorf("Scheduler.TickSize = %s, want 500ms", cfg.Scheduler.TickSize)
	}
	if cfg.Scheduler.BatchSize != 50 {
		t.Errorf("Scheduler.BatchSize = %d, want 50", cfg.Scheduler.BatchSize)
	}
	if cfg.Scheduler.MaxInflight != 500 {
		t.Errorf("Scheduler.MaxInflight = %d, want 500", cfg.Scheduler.MaxInflight)
	}
	if cfg.Scheduler.MisfireGraceMs != 30000 {
		t.Errorf("Scheduler.MisfireGraceMs = %d, want 30000", cfg.Scheduler.MisfireGraceMs)
	}
}

func TestLoad_EnvOverridesToml(t *testing.T) {
	path := writeTempTOML(t, validTOML)

	// Override DB URL via environment variable.
	t.Setenv("TICK_DB_URL", "postgres://override:pass@remotehost:5432/overridedb")
	// Override max_conns (multi-word key).
	t.Setenv("TICK_DB_MAX_CONNS", "50")
	// Override lease TTL.
	t.Setenv("TICK_LEASE_TTL", "45s")
	// Override log level.
	t.Setenv("TICK_LOG_LEVEL", "warn")
	// Override scheduler batch size.
	t.Setenv("TICK_SCHEDULER_BATCH_SIZE", "200")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load with env overrides: %v", err)
	}

	if cfg.DB.URL != "postgres://override:pass@remotehost:5432/overridedb" {
		t.Errorf("DB.URL = %q, want override URL", cfg.DB.URL)
	}
	if cfg.DB.MaxConns != 50 {
		t.Errorf("DB.MaxConns = %d, want 50 (env override)", cfg.DB.MaxConns)
	}
	if cfg.Lease.TTL != 45*time.Second {
		t.Errorf("Lease.TTL = %s, want 45s (env override)", cfg.Lease.TTL)
	}
	if cfg.Log.Level != "warn" {
		t.Errorf("Log.Level = %q, want warn (env override)", cfg.Log.Level)
	}
	if cfg.Scheduler.BatchSize != 200 {
		t.Errorf("Scheduler.BatchSize = %d, want 200 (env override)", cfg.Scheduler.BatchSize)
	}
}

func TestLoad_MissingRequiredURL(t *testing.T) {
	// TOML with empty DB URL should fail validation.
	tomlContent := `
[db]
url = ""
partition_count = 16

[lease]
ttl = "30s"
renew_interval = "10s"

[log]
level = "info"
`
	path := writeTempTOML(t, tomlContent)

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for empty DB.URL, got nil")
	}
	if !strings.Contains(err.Error(), "db.url is required") {
		t.Errorf("error = %q, want to contain 'db.url is required'", err.Error())
	}
}

func TestLoad_InvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		toml    string
		wantErr string
	}{
		{
			name: "partition_count_not_power_of_2_seven",
			toml: `
[db]
url = "postgres://localhost/db"
partition_count = 7
`,
			wantErr: "partition_count must be > 0 and a power of 2",
		},
		{
			name: "partition_count_not_power_of_2",
			toml: `
[db]
url = "postgres://localhost/db"
partition_count = 3
`,
			wantErr: "partition_count must be > 0 and a power of 2",
		},
		{
			name: "renew_interval_exceeds_ttl",
			toml: `
[db]
url = "postgres://localhost/db"

[lease]
ttl = "10s"
renew_interval = "15s"
`,
			wantErr: "lease.renew_interval",
		},
		{
			name: "invalid_log_level",
			toml: `
[db]
url = "postgres://localhost/db"

[log]
level = "verbose"
`,
			wantErr: "log.level must be one of",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempTOML(t, tt.toml)
			_, err := Load(path)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want to contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestLoad_DefaultsApplied(t *testing.T) {
	// Minimal valid TOML -- only the required field.
	tomlContent := `
[db]
url = "postgres://localhost/db"
`
	path := writeTempTOML(t, tomlContent)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	// Check all defaults are applied.
	if cfg.DB.MaxConns != 25 {
		t.Errorf("DB.MaxConns = %d, want default 25", cfg.DB.MaxConns)
	}
	if cfg.DB.MinConns != 5 {
		t.Errorf("DB.MinConns = %d, want default 5", cfg.DB.MinConns)
	}
	if cfg.DB.LeaseMaxConns != 5 {
		t.Errorf("DB.LeaseMaxConns = %d, want default 5", cfg.DB.LeaseMaxConns)
	}
	if cfg.DB.LeaseMinConns != 2 {
		t.Errorf("DB.LeaseMinConns = %d, want default 2", cfg.DB.LeaseMinConns)
	}
	if cfg.DB.PartitionCount != 16 {
		t.Errorf("DB.PartitionCount = %d, want default 16", cfg.DB.PartitionCount)
	}
	if cfg.Lease.TTL != 30*time.Second {
		t.Errorf("Lease.TTL = %s, want default 30s", cfg.Lease.TTL)
	}
	if cfg.Lease.RenewInterval != 5*time.Second {
		t.Errorf("Lease.RenewInterval = %s, want default 5s", cfg.Lease.RenewInterval)
	}
	if cfg.Lease.StaleThreshold != 60*time.Second {
		t.Errorf("Lease.StaleThreshold = %s, want default 60s", cfg.Lease.StaleThreshold)
	}
	if cfg.Log.Level != "info" {
		t.Errorf("Log.Level = %q, want default info", cfg.Log.Level)
	}
	if cfg.Log.Format != "json" {
		t.Errorf("Log.Format = %q, want default json", cfg.Log.Format)
	}
	if cfg.Scheduler.ScanWindow != 5*time.Minute {
		t.Errorf("Scheduler.ScanWindow = %s, want default 5m", cfg.Scheduler.ScanWindow)
	}
	if cfg.Scheduler.PromotionWindow != 2*time.Minute {
		t.Errorf("Scheduler.PromotionWindow = %s, want default 2m", cfg.Scheduler.PromotionWindow)
	}
	if cfg.Scheduler.TickSize != 1*time.Second {
		t.Errorf("Scheduler.TickSize = %s, want default 1s", cfg.Scheduler.TickSize)
	}
	if cfg.Scheduler.BatchSize != 100 {
		t.Errorf("Scheduler.BatchSize = %d, want default 100", cfg.Scheduler.BatchSize)
	}
	if cfg.Scheduler.MaxInflight != 1000 {
		t.Errorf("Scheduler.MaxInflight = %d, want default 1000", cfg.Scheduler.MaxInflight)
	}
	if cfg.Scheduler.MisfireGraceMs != 60000 {
		t.Errorf("Scheduler.MisfireGraceMs = %d, want default 60000", cfg.Scheduler.MisfireGraceMs)
	}

	// AppPartitionCount defaults
	if cfg.DB.AppPartitionCount != 256 {
		t.Errorf("DB.AppPartitionCount = %d, want default 256", cfg.DB.AppPartitionCount)
	}

	// Cluster defaults
	if cfg.Cluster.BindAddr != "127.0.0.1:7946" {
		t.Errorf("Cluster.BindAddr = %q, want default 127.0.0.1:7946", cfg.Cluster.BindAddr)
	}
	if cfg.Cluster.DataDir != "./data/raft" {
		t.Errorf("Cluster.DataDir = %q, want default ./data/raft", cfg.Cluster.DataDir)
	}
	if cfg.Cluster.StartupDelay != 3*time.Second {
		t.Errorf("Cluster.StartupDelay = %s, want default 3s", cfg.Cluster.StartupDelay)
	}
	if cfg.Cluster.NodeID == "" {
		t.Error("Cluster.NodeID should be auto-generated from hostname, got empty")
	}
	if cfg.Cluster.JoinAddr != "" {
		t.Errorf("Cluster.JoinAddr = %q, want empty (bootstrap new cluster)", cfg.Cluster.JoinAddr)
	}

	// Server defaults
	if cfg.Server.Addr != ":8080" {
		t.Errorf("Server.Addr = %q, want default :8080", cfg.Server.Addr)
	}
}

func TestLoad_MultipleValidationErrors(t *testing.T) {
	// TOML with multiple validation failures.
	tomlContent := `
[db]
url = ""
partition_count = 3

[lease]
ttl = "10s"
renew_interval = "15s"

[log]
level = "verbose"
`
	path := writeTempTOML(t, tomlContent)

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected multiple validation errors, got nil")
	}

	errMsg := err.Error()
	expected := []string{
		"db.url is required",
		"partition_count must be > 0 and a power of 2",
		"lease.renew_interval",
		"log.level must be one of",
	}
	for _, want := range expected {
		if !strings.Contains(errMsg, want) {
			t.Errorf("error missing %q, got: %s", want, errMsg)
		}
	}
}

func TestLoad_EnvOnlyConfig(t *testing.T) {
	// When the default config path does not exist, env-only config works.
	t.Setenv("TICK_DB_URL", "postgres://envonly:pass@localhost/envdb")

	cfg, err := Load(DefaultConfigPath)
	if err != nil {
		// The default config.toml may exist in the project root during
		// testing. If it does, this path loads it then overlays env.
		// If it doesn't exist, env-only config is used.
		// Either way, we need the DB URL to be set.
		t.Fatalf("Load with env only: %v", err)
	}

	if cfg.DB.URL != "postgres://envonly:pass@localhost/envdb" {
		t.Errorf("DB.URL = %q, want env override", cfg.DB.URL)
	}
}

func TestLoad_ExplicitPathMissing(t *testing.T) {
	_, err := Load("/nonexistent/path/config.toml")
	if err == nil {
		t.Fatal("expected error for missing explicit config path, got nil")
	}
	if !strings.Contains(err.Error(), "load config file") {
		t.Errorf("error = %q, want to contain 'load config file'", err.Error())
	}
}

func TestEnvCallback(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"TICK_DB_URL", "db.url"},
		{"TICK_DB_MAX_CONNS", "db.max_conns"},
		{"TICK_DB_LEASE_POOL_URL", "db.lease_pool_url"},
		{"TICK_LEASE_TTL", "lease.ttl"},
		{"TICK_LEASE_RENEW_INTERVAL", "lease.renew_interval"},
		{"TICK_LOG_LEVEL", "log.level"},
		{"TICK_LOG_FORMAT", "log.format"},
		{"TICK_SCHEDULER_BATCH_SIZE", "scheduler.batch_size"},
		{"TICK_SCHEDULER_SCAN_WINDOW", "scheduler.scan_window"},
		{"TICK_SCHEDULER_MISFIRE_GRACE_MS", "scheduler.misfire_grace_ms"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := envCallback(tt.input)
			if got != tt.want {
				t.Errorf("envCallback(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestValidate_DirectPartitionCountZero(t *testing.T) {
	// Test Validate directly with zero partition count, bypassing applyDefaults.
	cfg := Config{
		DB: DBConfig{
			URL:               "postgres://localhost/db",
			MaxConns:          25,
			MinConns:          5,
			PartitionCount:    0,
			AppPartitionCount: 256,
		},
		Lease: LeaseConfig{
			TTL:           30 * time.Second,
			RenewInterval: 5 * time.Second,
		},
		Log: LogConfig{Level: "info"},
	}

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for PartitionCount=0, got nil")
	}
	if !strings.Contains(err.Error(), "partition_count must be > 0 and a power of 2") {
		t.Errorf("error = %q, want partition_count error", err.Error())
	}
}

func TestLoad_AppPartitionCountValidation(t *testing.T) {
	tests := []struct {
		name    string
		toml    string
		wantErr string
	}{
		{
			name: "non_power_of_2",
			toml: `
[db]
url = "postgres://localhost/db"
app_partition_count = 100
`,
			wantErr: "app_partition_count must be > 0 and a power of 2",
		},
		{
			name: "zero",
			toml: `
[db]
url = "postgres://localhost/db"
app_partition_count = 0
`,
			// Zero triggers default (256), so no error expected.
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempTOML(t, tt.toml)
			_, err := Load(path)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want to contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestLoad_ClusterConfigDefaults(t *testing.T) {
	tomlContent := `
[db]
url = "postgres://localhost/db"
`
	path := writeTempTOML(t, tomlContent)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Cluster.BindAddr != "127.0.0.1:7946" {
		t.Errorf("Cluster.BindAddr = %q, want 127.0.0.1:7946", cfg.Cluster.BindAddr)
	}
	if cfg.Cluster.DataDir != "./data/raft" {
		t.Errorf("Cluster.DataDir = %q, want ./data/raft", cfg.Cluster.DataDir)
	}
	if cfg.Cluster.StartupDelay != 3*time.Second {
		t.Errorf("Cluster.StartupDelay = %s, want 3s", cfg.Cluster.StartupDelay)
	}
}

func TestLoad_ClusterJoinAddrRequiresBindAddr(t *testing.T) {
	// Directly test via Validate since koanf will populate defaults.
	cfg := Config{
		DB: DBConfig{
			URL:               "postgres://localhost/db",
			MaxConns:          25,
			MinConns:          5,
			PartitionCount:    16,
			AppPartitionCount: 256,
		},
		Lease: LeaseConfig{
			TTL:           30 * time.Second,
			RenewInterval: 5 * time.Second,
		},
		Log: LogConfig{Level: "info"},
		Cluster: ClusterConfig{
			JoinAddr: "10.0.0.1:7946",
			BindAddr: "", // Empty bind_addr with non-empty join_addr should fail.
		},
	}

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for empty bind_addr with join_addr set, got nil")
	}
	if !strings.Contains(err.Error(), "cluster.bind_addr must not be empty") {
		t.Errorf("error = %q, want cluster.bind_addr error", err.Error())
	}
}

func TestEnvCallback_Cluster(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"TICK_CLUSTER_BIND_ADDR", "cluster.bind_addr"},
		{"TICK_CLUSTER_DATA_DIR", "cluster.data_dir"},
		{"TICK_CLUSTER_NODE_ID", "cluster.node_id"},
		{"TICK_CLUSTER_JOIN_ADDR", "cluster.join_addr"},
		{"TICK_CLUSTER_STARTUP_DELAY", "cluster.startup_delay"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := envCallback(tt.input)
			if got != tt.want {
				t.Errorf("envCallback(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestEnvCallback_Server(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"TICK_SERVER_ADDR", "server.addr"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := envCallback(tt.input)
			if got != tt.want {
				t.Errorf("envCallback(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestValidate_PowerOfTwo(t *testing.T) {
	tests := []struct {
		n    int
		want bool
	}{
		{1, true},
		{2, true},
		{4, true},
		{8, true},
		{16, true},
		{32, true},
		{3, false},
		{5, false},
		{6, false},
		{0, false},
		{-1, false},
	}
	for _, tt := range tests {
		got := isPowerOfTwo(tt.n)
		if got != tt.want {
			t.Errorf("isPowerOfTwo(%d) = %v, want %v", tt.n, got, tt.want)
		}
	}
}

func TestLoad_WheelConfigDefaults(t *testing.T) {
	tomlContent := `
[db]
url = "postgres://localhost/db"
`
	path := writeTempTOML(t, tomlContent)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Wheel.PromotionWindow != 2*time.Minute {
		t.Errorf("Wheel.PromotionWindow = %s, want default 2m", cfg.Wheel.PromotionWindow)
	}
	if cfg.Wheel.DispatchQueueDepth != 5000 {
		t.Errorf("Wheel.DispatchQueueDepth = %d, want default 5000", cfg.Wheel.DispatchQueueDepth)
	}
	if cfg.Wheel.RebalanceGracePeriod != 45*time.Second {
		t.Errorf("Wheel.RebalanceGracePeriod = %s, want default 45s", cfg.Wheel.RebalanceGracePeriod)
	}
	if cfg.Wheel.PromotionPollInterval != 10*time.Second {
		t.Errorf("Wheel.PromotionPollInterval = %s, want default 10s", cfg.Wheel.PromotionPollInterval)
	}
}

func TestLoad_WheelConfigEnvOverride(t *testing.T) {
	tomlContent := `
[db]
url = "postgres://localhost/db"
`
	path := writeTempTOML(t, tomlContent)

	t.Setenv("TICK_WHEEL_PROMOTION_WINDOW", "5m")
	t.Setenv("TICK_WHEEL_DISPATCH_QUEUE_DEPTH", "10000")
	t.Setenv("TICK_WHEEL_REBALANCE_GRACE_PERIOD", "60s")
	t.Setenv("TICK_WHEEL_PROMOTION_POLL_INTERVAL", "30s")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Wheel.PromotionWindow != 5*time.Minute {
		t.Errorf("Wheel.PromotionWindow = %s, want 5m (env override)", cfg.Wheel.PromotionWindow)
	}
	if cfg.Wheel.DispatchQueueDepth != 10000 {
		t.Errorf("Wheel.DispatchQueueDepth = %d, want 10000 (env override)", cfg.Wheel.DispatchQueueDepth)
	}
	if cfg.Wheel.RebalanceGracePeriod != 60*time.Second {
		t.Errorf("Wheel.RebalanceGracePeriod = %s, want 60s (env override)", cfg.Wheel.RebalanceGracePeriod)
	}
	if cfg.Wheel.PromotionPollInterval != 30*time.Second {
		t.Errorf("Wheel.PromotionPollInterval = %s, want 30s (env override)", cfg.Wheel.PromotionPollInterval)
	}
}

func TestEnvCallback_Wheel(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"TICK_WHEEL_PROMOTION_WINDOW", "wheel.promotion_window"},
		{"TICK_WHEEL_DISPATCH_QUEUE_DEPTH", "wheel.dispatch_queue_depth"},
		{"TICK_WHEEL_REBALANCE_GRACE_PERIOD", "wheel.rebalance_grace_period"},
		{"TICK_WHEEL_PROMOTION_POLL_INTERVAL", "wheel.promotion_poll_interval"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := envCallback(tt.input)
			if got != tt.want {
				t.Errorf("envCallback(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestLoad_NodeIDAutoGeneration(t *testing.T) {
	tomlContent := `
[db]
url = "postgres://localhost/db"
`
	t.Run("auto_generated", func(t *testing.T) {
		path := writeTempTOML(t, tomlContent)
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}

		hostname, err := os.Hostname()
		if err != nil {
			t.Fatalf("os.Hostname: %v", err)
		}

		if cfg.Cluster.NodeID != hostname {
			t.Errorf("Cluster.NodeID = %q, want %q (auto-generated hostname)", cfg.Cluster.NodeID, hostname)
		}
	})

	t.Run("explicit_preserved", func(t *testing.T) {
		path := writeTempTOML(t, tomlContent)
		t.Setenv("TICK_CLUSTER_NODE_ID", "my-node-1")

		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}

		if cfg.Cluster.NodeID != "my-node-1" {
			t.Errorf("Cluster.NodeID = %q, want my-node-1 (explicit)", cfg.Cluster.NodeID)
		}
	})
}
