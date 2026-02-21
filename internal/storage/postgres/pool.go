// Package postgres provides PostgreSQL storage infrastructure including
// dual connection pools and programmatic migration execution.
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tickengine/tick-engine/internal/config"
)

// Pools holds two separate pgxpool.Pool instances: a larger general pool
// for CRUD operations and queries, and a smaller dedicated pool for lease
// heartbeats and renewals. The separation ensures lease operations are
// never starved by heavy query load.
type Pools struct {
	General *pgxpool.Pool // For CRUD, queries, materialization.
	Lease   *pgxpool.Pool // For lease heartbeats/renewals -- must never be starved.
}

// NewPools creates dual connection pools from the given database configuration.
// Both pools are pinged to verify connectivity before returning. If the lease
// pool fails to initialize, the general pool is closed before returning the error.
func NewPools(ctx context.Context, cfg config.DBConfig) (*Pools, error) {
	// --- General pool ---
	generalCfg, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse general pool config: %w", err)
	}
	generalCfg.MaxConns = cfg.MaxConns
	generalCfg.MinConns = cfg.MinConns
	generalCfg.HealthCheckPeriod = 30 * time.Second
	generalCfg.MaxConnIdleTime = 10 * time.Minute

	generalPool, err := pgxpool.NewWithConfig(ctx, generalCfg)
	if err != nil {
		return nil, fmt.Errorf("create general pool: %w", err)
	}

	if err := generalPool.Ping(ctx); err != nil {
		generalPool.Close()
		return nil, fmt.Errorf("ping general pool: %w", err)
	}

	// --- Lease pool ---
	leaseDSN := cfg.LeasePoolURL
	if leaseDSN == "" {
		leaseDSN = cfg.URL // Fall back to general URL.
	}

	leaseCfg, err := pgxpool.ParseConfig(leaseDSN)
	if err != nil {
		generalPool.Close()
		return nil, fmt.Errorf("parse lease pool config: %w", err)
	}
	leaseCfg.MaxConns = cfg.LeaseMaxConns
	leaseCfg.MinConns = cfg.LeaseMinConns
	leaseCfg.HealthCheckPeriod = 10 * time.Second
	leaseCfg.MaxConnIdleTime = 5 * time.Minute

	leasePool, err := pgxpool.NewWithConfig(ctx, leaseCfg)
	if err != nil {
		generalPool.Close()
		return nil, fmt.Errorf("create lease pool: %w", err)
	}

	if err := leasePool.Ping(ctx); err != nil {
		leasePool.Close()
		generalPool.Close()
		return nil, fmt.Errorf("ping lease pool: %w", err)
	}

	return &Pools{General: generalPool, Lease: leasePool}, nil
}

// Close shuts down both connection pools.
func (p *Pools) Close() {
	p.General.Close()
	p.Lease.Close()
}
