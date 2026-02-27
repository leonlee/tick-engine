// Package config provides application configuration loading and validation.
// Configuration is loaded from a TOML file with TICK_ prefixed environment
// variable overrides. Missing required values cause immediate startup failure.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/knadh/koanf/parsers/toml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
	"github.com/tickengine/tick-engine/internal/backpressure"
)

// Config is the top-level application configuration.
type Config struct {
	DB         DBConfig         `koanf:"db"`
	Lease      LeaseConfig      `koanf:"lease"`
	Log        LogConfig        `koanf:"log"`
	Scheduler  SchedulerConfig  `koanf:"scheduler"`
	Cluster    ClusterConfig    `koanf:"cluster"`
	Server     ServerConfig     `koanf:"server"`
	Ops        OpsConfig        `koanf:"ops"`
	Dispatcher DispatcherConfig `koanf:"dispatcher"`
	Wheel      WheelConfig      `koanf:"wheel"`
	WebSocket  WebSocketConfig  `koanf:"websocket"`
	Control      ControlConfig                  `koanf:"control"`
	DAG          DAGConfig                      `koanf:"dag"`
	Backpressure backpressure.BackpressureConfig `koanf:"backpressure"`
	Retention    RetentionConfig                  `koanf:"retention"`
}

// RetentionConfig holds data retention purge settings.
// TTL=0 disables retention for that entity type (no purging).
type RetentionConfig struct {
	PurgeInterval      time.Duration `koanf:"purge_interval"`       // Default: 1h
	BatchSize          int           `koanf:"batch_size"`           // Default: 1000
	MaxBatchesPerCycle int           `koanf:"max_batches_per_cycle"` // Default: 50
	BatchSleepMs       int           `koanf:"batch_sleep_ms"`       // Default: 100
	JobTTL             time.Duration `koanf:"job_ttl"`              // Default: 720h (30 days)
	DeadLetterTTL      time.Duration `koanf:"dead_letter_ttl"`      // Default: 2160h (90 days)
	AuditLogTTL        time.Duration `koanf:"audit_log_ttl"`        // Default: 8760h (365 days)
}

// WheelConfig holds per-partition time wheel settings.
// Tick interval (1s) and slot count (60) are hardcoded per CONTEXT.md.
type WheelConfig struct {
	PromotionWindow       time.Duration `koanf:"promotion_window"`        // Default: 2m
	DispatchQueueDepth    int           `koanf:"dispatch_queue_depth"`     // Default: 5000
	RebalanceGracePeriod  time.Duration `koanf:"rebalance_grace_period"`   // Default: 45s
	PromotionPollInterval time.Duration `koanf:"promotion_poll_interval"`  // Default: 10s
	DrainTimeout          time.Duration `koanf:"drain_timeout"`            // Default: 30s
}

// WebSocketConfig holds WebSocket server settings for executor connections.
type WebSocketConfig struct {
	Addr            string        `koanf:"addr"`              // Default: ":8081"
	ReadBufferSize  int           `koanf:"read_buffer_size"`  // Default: 4096
	WriteBufferSize int           `koanf:"write_buffer_size"` // Default: 4096
	SendChannelSize int           `koanf:"send_channel_size"` // Default: 256
	PingInterval    time.Duration `koanf:"ping_interval"`     // Default: 15s
	PongTimeout     time.Duration `koanf:"pong_timeout"`      // Default: 45s (3x ping)
	HintAckTimeout  time.Duration `koanf:"hint_ack_timeout"`  // Default: 10s
	GracePeriod     time.Duration `koanf:"grace_period"`      // Default: 30s
	MaxMessageSize  int64         `koanf:"max_message_size"`  // Default: 65536
	AuthToken       string        `koanf:"auth_token"`        // Pre-shared token; empty means no auth required
}

// ControlConfig holds control plane settings.
type ControlConfig struct {
	DefaultTTLSeconds int64 `koanf:"default_ttl_seconds"` // Default: 300 (5 minutes)
}

// DAGConfig holds DAG dependency resolution settings.
type DAGConfig struct {
	DepTimeoutDefault time.Duration `koanf:"dep_timeout_default"` // Default: 30m
	SweepInterval     time.Duration `koanf:"sweep_interval"`      // Default: 10s
	MaxCascadeDepth   int           `koanf:"max_cascade_depth"`   // Default: 100
}

// OpsConfig holds observability/ops server settings.
type OpsConfig struct {
	Addr string `koanf:"addr"` // Default: ":9090"
}

// ServerConfig holds HTTP server settings.
type ServerConfig struct {
	Addr string `koanf:"addr"` // Default: ":8080"
}

// DBConfig holds database connection and pool settings.
type DBConfig struct {
	URL               string `koanf:"url"`                 // Required. PostgreSQL connection string for general pool.
	MaxConns          int32  `koanf:"max_conns"`           // Default: 25
	MinConns          int32  `koanf:"min_conns"`           // Default: 5
	LeasePoolURL      string `koanf:"lease_pool_url"`      // Optional. Falls back to URL if empty.
	LeaseMaxConns     int32  `koanf:"lease_max_conns"`     // Default: 5
	LeaseMinConns     int32  `koanf:"lease_min_conns"`     // Default: 2
	PartitionCount    int    `koanf:"partition_count"`      // Default: 16 (DB-level hash partitions for query performance)
	AppPartitionCount int    `koanf:"app_partition_count"`  // Default: 256 (application-level partitions for lease ownership)
}

// LeaseConfig holds partition lease timing settings.
type LeaseConfig struct {
	TTL            time.Duration `koanf:"ttl"`              // Default: 30s
	RenewInterval  time.Duration `koanf:"renew_interval"`   // Default: 5s
	StaleThreshold time.Duration `koanf:"stale_threshold"`  // Default: 60s
}

// LogConfig holds logging settings.
type LogConfig struct {
	Level  string `koanf:"level"`  // Default: "info"
	Format string `koanf:"format"` // Default: "json"
}

// SchedulerConfig holds scheduler loop settings.
type SchedulerConfig struct {
	ScanWindow      time.Duration `koanf:"scan_window"`      // Default: 5m
	PromotionWindow time.Duration `koanf:"promotion_window"` // Default: 2m
	TickSize        time.Duration `koanf:"tick_size"`         // Default: 1s
	BatchSize       int           `koanf:"batch_size"`        // Default: 100
	MaxInflight     int           `koanf:"max_inflight"`      // Default: 1000
	MisfireGraceMs  int64         `koanf:"misfire_grace_ms"`  // Default: 60000
}

// ClusterConfig holds Raft cluster membership and coordination settings.
type ClusterConfig struct {
	NodeID       string        `koanf:"node_id"`       // Required for multi-node. Auto-generated if empty.
	BindAddr     string        `koanf:"bind_addr"`     // Default: "127.0.0.1:7946"
	DataDir      string        `koanf:"data_dir"`      // Default: "./data/raft"
	JoinAddr     string        `koanf:"join_addr"`     // Empty = bootstrap new cluster.
	StartupDelay time.Duration `koanf:"startup_delay"` // Default: 3s (within 2-5s per design)
}

// DispatcherConfig holds job execution dispatcher settings.
type DispatcherConfig struct {
	HeartbeatInterval        time.Duration `koanf:"heartbeat_interval"`         // Default: 5s
	HeartbeatTimeout         time.Duration `koanf:"heartbeat_timeout"`          // Default: 30s
	DefaultTimeoutMs         int64         `koanf:"default_timeout_ms"`         // Default: 300000 (5 min)
	MaxConcurrentPerExecutor int           `koanf:"max_concurrent_per_executor"` // Default: 100
	RecoveryBatchSize        int           `koanf:"recovery_batch_size"`        // Default: 50
	RecoveryScanInterval     time.Duration `koanf:"recovery_scan_interval"`     // Default: 30s
	DeadLetterRetentionDays  int           `koanf:"dead_letter_retention_days"` // Default: 30
}

// DefaultConfigPath is the default config file location.
const DefaultConfigPath = "config.toml"

// Load reads configuration from a TOML file at path and overlays TICK_
// prefixed environment variables. If path is the default and the file does
// not exist, loading continues with env-only configuration. An explicit
// non-default path that does not exist returns an error.
func Load(path string) (*Config, error) {
	k := koanf.New(".")

	// Load TOML file. Missing default path is acceptable.
	if err := k.Load(file.Provider(path), toml.Parser()); err != nil {
		if path != DefaultConfigPath || !os.IsNotExist(err) {
			return nil, fmt.Errorf("load config file: %w", err)
		}
		// Default path missing — continue with env-only config.
	}

	// Overlay TICK_ prefixed environment variables.
	// The callback maps e.g. TICK_DB_URL -> db.url, TICK_DB_MAX_CONNS -> db.max_conns,
	// TICK_SCHEDULER_BATCH_SIZE -> scheduler.batch_size.
	if err := k.Load(env.Provider("TICK_", ".", envCallback), nil); err != nil {
		return nil, fmt.Errorf("load env vars: %w", err)
	}

	var cfg Config
	if err := k.Unmarshal("", &cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	if err := cfg.applyDefaults(); err != nil {
		return nil, fmt.Errorf("apply defaults: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &cfg, nil
}

// envCallback transforms TICK_ prefixed environment variable names into
// koanf key paths. It strips the TICK_ prefix, lowercases the remainder,
// and replaces the first underscore (section boundary) with ".".
// Subsequent underscores within the section key are preserved.
//
// Examples:
//
//	TICK_DB_URL          -> db.url
//	TICK_DB_MAX_CONNS    -> db.max_conns
//	TICK_LEASE_TTL       -> lease.ttl
//	TICK_LOG_LEVEL       -> log.level
//	TICK_SCHEDULER_BATCH_SIZE -> scheduler.batch_size
func envCallback(s string) string {
	key := strings.ToLower(strings.TrimPrefix(s, "TICK_"))
	for _, prefix := range []string{"retention", "backpressure", "dag", "websocket", "control", "wheel", "ops", "dispatcher", "server", "cluster", "scheduler", "lease", "log", "db"} {
		if strings.HasPrefix(key, prefix+"_") {
			return prefix + "." + key[len(prefix)+1:]
		}
	}
	return key
}

// applyDefaults sets zero-value fields to their documented defaults.
// Returns an error if auto-generation of required values fails (e.g., hostname lookup).
func (c *Config) applyDefaults() error {
	// DB defaults
	if c.DB.MaxConns == 0 {
		c.DB.MaxConns = 25
	}
	if c.DB.MinConns == 0 {
		c.DB.MinConns = 5
	}
	if c.DB.LeaseMaxConns == 0 {
		c.DB.LeaseMaxConns = 5
	}
	if c.DB.LeaseMinConns == 0 {
		c.DB.LeaseMinConns = 2
	}
	if c.DB.PartitionCount == 0 {
		c.DB.PartitionCount = 16
	}
	if c.DB.AppPartitionCount == 0 {
		c.DB.AppPartitionCount = 256
	}

	// Lease defaults
	if c.Lease.TTL == 0 {
		c.Lease.TTL = 30 * time.Second
	}
	if c.Lease.RenewInterval == 0 {
		c.Lease.RenewInterval = 5 * time.Second
	}
	if c.Lease.StaleThreshold == 0 {
		c.Lease.StaleThreshold = 60 * time.Second
	}

	// Log defaults
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	if c.Log.Format == "" {
		c.Log.Format = "json"
	}

	// Scheduler defaults
	if c.Scheduler.ScanWindow == 0 {
		c.Scheduler.ScanWindow = 5 * time.Minute
	}
	if c.Scheduler.PromotionWindow == 0 {
		c.Scheduler.PromotionWindow = 2 * time.Minute
	}
	if c.Scheduler.TickSize == 0 {
		c.Scheduler.TickSize = 1 * time.Second
	}
	if c.Scheduler.BatchSize == 0 {
		c.Scheduler.BatchSize = 100
	}
	if c.Scheduler.MaxInflight == 0 {
		c.Scheduler.MaxInflight = 1000
	}
	if c.Scheduler.MisfireGraceMs == 0 {
		c.Scheduler.MisfireGraceMs = 60000
	}

	// Dispatcher defaults
	if c.Dispatcher.HeartbeatInterval == 0 {
		c.Dispatcher.HeartbeatInterval = 5 * time.Second
	}
	if c.Dispatcher.HeartbeatTimeout == 0 {
		c.Dispatcher.HeartbeatTimeout = 30 * time.Second
	}
	if c.Dispatcher.DefaultTimeoutMs == 0 {
		c.Dispatcher.DefaultTimeoutMs = 300000 // 5 minutes
	}
	if c.Dispatcher.MaxConcurrentPerExecutor == 0 {
		c.Dispatcher.MaxConcurrentPerExecutor = 100
	}
	if c.Dispatcher.RecoveryBatchSize == 0 {
		c.Dispatcher.RecoveryBatchSize = 50
	}
	if c.Dispatcher.RecoveryScanInterval == 0 {
		c.Dispatcher.RecoveryScanInterval = 30 * time.Second
	}
	if c.Dispatcher.DeadLetterRetentionDays == 0 {
		c.Dispatcher.DeadLetterRetentionDays = 30
	}

	// Server defaults
	if c.Server.Addr == "" {
		c.Server.Addr = ":8080"
	}

	// Ops defaults
	if c.Ops.Addr == "" {
		c.Ops.Addr = ":9090"
	}

	// Wheel defaults
	if c.Wheel.PromotionWindow == 0 {
		c.Wheel.PromotionWindow = 2 * time.Minute
	}
	if c.Wheel.DispatchQueueDepth == 0 {
		c.Wheel.DispatchQueueDepth = 5000
	}
	if c.Wheel.RebalanceGracePeriod == 0 {
		c.Wheel.RebalanceGracePeriod = 45 * time.Second
	}
	if c.Wheel.PromotionPollInterval == 0 {
		c.Wheel.PromotionPollInterval = 10 * time.Second
	}
	if c.Wheel.DrainTimeout == 0 {
		c.Wheel.DrainTimeout = 30 * time.Second
	}

	// WebSocket defaults
	if c.WebSocket.Addr == "" {
		c.WebSocket.Addr = ":8081"
	}
	if c.WebSocket.ReadBufferSize == 0 {
		c.WebSocket.ReadBufferSize = 4096
	}
	if c.WebSocket.WriteBufferSize == 0 {
		c.WebSocket.WriteBufferSize = 4096
	}
	if c.WebSocket.SendChannelSize == 0 {
		c.WebSocket.SendChannelSize = 256
	}
	if c.WebSocket.PingInterval == 0 {
		c.WebSocket.PingInterval = 15 * time.Second
	}
	if c.WebSocket.PongTimeout == 0 {
		c.WebSocket.PongTimeout = 45 * time.Second
	}
	if c.WebSocket.HintAckTimeout == 0 {
		c.WebSocket.HintAckTimeout = 10 * time.Second
	}
	if c.WebSocket.GracePeriod == 0 {
		c.WebSocket.GracePeriod = 30 * time.Second
	}
	if c.WebSocket.MaxMessageSize == 0 {
		c.WebSocket.MaxMessageSize = 65536
	}

	// Control defaults
	if c.Control.DefaultTTLSeconds == 0 {
		c.Control.DefaultTTLSeconds = 300
	}

	// DAG defaults
	if c.DAG.DepTimeoutDefault == 0 {
		c.DAG.DepTimeoutDefault = 30 * time.Minute
	}
	if c.DAG.SweepInterval == 0 {
		c.DAG.SweepInterval = 10 * time.Second
	}
	if c.DAG.MaxCascadeDepth == 0 {
		c.DAG.MaxCascadeDepth = 100
	}

	// Backpressure defaults
	if c.Backpressure.PerTenantHighWater == 0 {
		c.Backpressure.PerTenantHighWater = 1000
	}
	if c.Backpressure.PerTenantLowWater == 0 {
		c.Backpressure.PerTenantLowWater = 500
	}
	if c.Backpressure.GlobalCeiling == 0 {
		c.Backpressure.GlobalCeiling = 10000
	}
	if c.Backpressure.MinHoldTime == 0 {
		c.Backpressure.MinHoldTime = 10 * time.Second
	}

	// Retention defaults.
	// Operational parameters default to sane values.
	// TTL fields default to recommended values but TTL=0 means "never delete"
	// (disabled). To allow explicit TTL=0, we only default when the entire
	// retention section is unconfigured (all fields zero).
	retentionUnconfigured := c.Retention.PurgeInterval == 0 &&
		c.Retention.BatchSize == 0 &&
		c.Retention.MaxBatchesPerCycle == 0 &&
		c.Retention.BatchSleepMs == 0 &&
		c.Retention.JobTTL == 0 &&
		c.Retention.DeadLetterTTL == 0 &&
		c.Retention.AuditLogTTL == 0

	if c.Retention.PurgeInterval == 0 {
		c.Retention.PurgeInterval = 1 * time.Hour
	}
	if c.Retention.BatchSize == 0 {
		c.Retention.BatchSize = 1000
	}
	if c.Retention.MaxBatchesPerCycle == 0 {
		c.Retention.MaxBatchesPerCycle = 50
	}
	if c.Retention.BatchSleepMs == 0 {
		c.Retention.BatchSleepMs = 100
	}
	// TTL fields: only apply defaults when the entire retention section is
	// unconfigured. When the user has touched any retention field, TTL=0
	// is treated as "disabled" (no purging for that entity type).
	if retentionUnconfigured {
		c.Retention.JobTTL = 720 * time.Hour       // 30 days
		c.Retention.DeadLetterTTL = 2160 * time.Hour  // 90 days
		c.Retention.AuditLogTTL = 8760 * time.Hour    // 365 days
	}

	// Cluster defaults
	if c.Cluster.BindAddr == "" {
		c.Cluster.BindAddr = "127.0.0.1:7946"
	}
	if c.Cluster.DataDir == "" {
		c.Cluster.DataDir = "./data/raft"
	}
	if c.Cluster.StartupDelay == 0 {
		c.Cluster.StartupDelay = 3 * time.Second
	}
	if c.Cluster.NodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("auto-generate node ID: %w", err)
		}
		c.Cluster.NodeID = hostname
	}

	return nil
}

// Validate checks all configuration invariants and returns a combined error
// listing every violation (not just the first).
func (c *Config) Validate() error {
	var errs []error

	if c.DB.URL == "" {
		errs = append(errs, errors.New("db.url is required"))
	}
	if c.DB.MaxConns <= 0 {
		errs = append(errs, fmt.Errorf("db.max_conns must be > 0, got %d", c.DB.MaxConns))
	}
	if c.DB.PartitionCount <= 0 || !isPowerOfTwo(c.DB.PartitionCount) {
		errs = append(errs, fmt.Errorf("db.partition_count must be > 0 and a power of 2, got %d", c.DB.PartitionCount))
	}
	if c.DB.AppPartitionCount <= 0 || !isPowerOfTwo(c.DB.AppPartitionCount) {
		errs = append(errs, fmt.Errorf("db.app_partition_count must be > 0 and a power of 2, got %d", c.DB.AppPartitionCount))
	}
	if c.Lease.TTL <= 0 {
		errs = append(errs, fmt.Errorf("lease.ttl must be > 0, got %s", c.Lease.TTL))
	}
	if c.Lease.RenewInterval >= c.Lease.TTL {
		errs = append(errs, fmt.Errorf("lease.renew_interval (%s) must be < lease.ttl (%s)", c.Lease.RenewInterval, c.Lease.TTL))
	}

	if c.Cluster.JoinAddr != "" && c.Cluster.BindAddr == "" {
		errs = append(errs, errors.New("cluster.bind_addr must not be empty when cluster.join_addr is set"))
	}

	// Dispatcher validation
	if c.Dispatcher.HeartbeatInterval <= 0 {
		errs = append(errs, fmt.Errorf("dispatcher.heartbeat_interval must be > 0, got %s", c.Dispatcher.HeartbeatInterval))
	}
	if c.Dispatcher.HeartbeatTimeout <= c.Dispatcher.HeartbeatInterval {
		errs = append(errs, fmt.Errorf("dispatcher.heartbeat_timeout (%s) must be > dispatcher.heartbeat_interval (%s)", c.Dispatcher.HeartbeatTimeout, c.Dispatcher.HeartbeatInterval))
	}
	if c.Dispatcher.DefaultTimeoutMs <= 0 {
		errs = append(errs, fmt.Errorf("dispatcher.default_timeout_ms must be > 0, got %d", c.Dispatcher.DefaultTimeoutMs))
	}
	if c.Dispatcher.MaxConcurrentPerExecutor <= 0 {
		errs = append(errs, fmt.Errorf("dispatcher.max_concurrent_per_executor must be > 0, got %d", c.Dispatcher.MaxConcurrentPerExecutor))
	}

	// Wheel validation
	if c.Wheel.PromotionWindow <= 0 {
		errs = append(errs, fmt.Errorf("wheel.promotion_window must be > 0, got %s", c.Wheel.PromotionWindow))
	}
	if c.Wheel.DispatchQueueDepth <= 0 {
		errs = append(errs, fmt.Errorf("wheel.dispatch_queue_depth must be > 0, got %d", c.Wheel.DispatchQueueDepth))
	}
	if c.Wheel.RebalanceGracePeriod <= 0 {
		errs = append(errs, fmt.Errorf("wheel.rebalance_grace_period must be > 0, got %s", c.Wheel.RebalanceGracePeriod))
	}
	if c.Wheel.PromotionPollInterval <= 0 {
		errs = append(errs, fmt.Errorf("wheel.promotion_poll_interval must be > 0, got %s", c.Wheel.PromotionPollInterval))
	}

	// WebSocket validation
	if c.WebSocket.PingInterval <= 0 {
		errs = append(errs, fmt.Errorf("websocket.ping_interval must be > 0, got %s", c.WebSocket.PingInterval))
	}
	if c.WebSocket.PongTimeout <= c.WebSocket.PingInterval {
		errs = append(errs, fmt.Errorf("websocket.pong_timeout (%s) must be > websocket.ping_interval (%s)", c.WebSocket.PongTimeout, c.WebSocket.PingInterval))
	}
	if c.WebSocket.GracePeriod <= 0 {
		errs = append(errs, fmt.Errorf("websocket.grace_period must be > 0, got %s", c.WebSocket.GracePeriod))
	}
	if c.WebSocket.HintAckTimeout <= 0 {
		errs = append(errs, fmt.Errorf("websocket.hint_ack_timeout must be > 0, got %s", c.WebSocket.HintAckTimeout))
	}

	// Backpressure validation
	if c.Backpressure.PerTenantHighWater <= c.Backpressure.PerTenantLowWater {
		errs = append(errs, fmt.Errorf("backpressure.per_tenant_high_water (%d) must be > backpressure.per_tenant_low_water (%d)", c.Backpressure.PerTenantHighWater, c.Backpressure.PerTenantLowWater))
	}
	if c.Backpressure.GlobalCeiling <= 0 {
		errs = append(errs, fmt.Errorf("backpressure.global_ceiling must be > 0, got %d", c.Backpressure.GlobalCeiling))
	}
	if c.Backpressure.MinHoldTime <= 0 {
		errs = append(errs, fmt.Errorf("backpressure.min_hold_time must be > 0, got %s", c.Backpressure.MinHoldTime))
	}

	validLevels := map[string]bool{"debug": true, "info": true, "warn": true, "error": true}
	if !validLevels[c.Log.Level] {
		errs = append(errs, fmt.Errorf("log.level must be one of [debug, info, warn, error], got %q", c.Log.Level))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// isPowerOfTwo returns true if n is a positive power of two.
func isPowerOfTwo(n int) bool {
	return n > 0 && (n&(n-1)) == 0
}

// BPEnabled returns whether backpressure is enabled. Reads TICK_BP_ENABLED
// env var. Default is true. Returns false only when explicitly set to "false" or "0".
func BPEnabled() bool {
	v := os.Getenv("TICK_BP_ENABLED")
	if v == "" {
		return true
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return true // Invalid value treated as enabled
	}
	return b
}

// ApplyBPEnvOverrides reads TICK_BP_ prefixed environment variables and
// overrides the given BackpressureConfig values. This provides a shorter
// operator-friendly prefix alongside the koanf TICK_BACKPRESSURE_* mapping.
// Invalid values are logged as warnings and silently ignored (falling back
// to the existing config value). Returns the modified config.
func ApplyBPEnvOverrides(cfg backpressure.BackpressureConfig, logger *slog.Logger) backpressure.BackpressureConfig {
	if v := os.Getenv("TICK_BP_HIGH_WATER"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.PerTenantHighWater = n
		} else if logger != nil {
			logger.Warn("invalid TICK_BP_HIGH_WATER, using existing value", "value", v)
		}
	}
	if v := os.Getenv("TICK_BP_LOW_WATER"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.PerTenantLowWater = n
		} else if logger != nil {
			logger.Warn("invalid TICK_BP_LOW_WATER, using existing value", "value", v)
		}
	}
	if v := os.Getenv("TICK_BP_GLOBAL_CEILING"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.GlobalCeiling = n
		} else if logger != nil {
			logger.Warn("invalid TICK_BP_GLOBAL_CEILING, using existing value", "value", v)
		}
	}
	if v := os.Getenv("TICK_BP_HOLD_TIME"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.MinHoldTime = d
		} else if logger != nil {
			logger.Warn("invalid TICK_BP_HOLD_TIME, using existing value", "value", v)
		}
	}
	return cfg
}
