package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tickengine/tick-engine/internal/api"
	"github.com/tickengine/tick-engine/internal/cluster"
	"github.com/tickengine/tick-engine/internal/config"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/scheduler"
	"github.com/tickengine/tick-engine/internal/storage/postgres"
)

// nodeCounter adapts cluster.Node to the partition.MemberCounter interface.
type nodeCounter struct{ node *cluster.Node }

func (n *nodeCounter) MemberCount() int { return len(n.node.Members()) }

func main() {
	ctx := context.Background()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// 1. Config
	cfg, err := config.Load(config.DefaultConfigPath)
	if err != nil {
		logger.Error("config load failed", "error", err)
		os.Exit(1)
	}
	logger.Info("config loaded", "node_id", cfg.Cluster.NodeID)

	// 2. Pools (do NOT defer Close -- shutdown is explicit and ordered)
	pools, err := postgres.NewPools(ctx, cfg.DB)
	if err != nil {
		logger.Error("pool creation failed", "error", err)
		os.Exit(1)
	}
	logger.Info("pools ready")

	// 3. Migrations
	if err := postgres.RunMigrations(ctx, cfg.DB.URL); err != nil {
		pools.Close()
		logger.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	logger.Info("migrations complete")

	// 4. Partition bootstrap
	bootstrapResult, err := partition.Bootstrap(partition.BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        cfg.Cluster.NodeID,
			BindAddr:  cfg.Cluster.BindAddr,
			DataDir:   cfg.Cluster.DataDir,
			JoinAddr:  cfg.Cluster.JoinAddr,
			Bootstrap: cfg.Cluster.JoinAddr == "",
		},
		PartitionCount: cfg.DB.AppPartitionCount,
	})
	if err != nil {
		pools.Close()
		logger.Error("partition bootstrap failed", "error", err)
		os.Exit(1)
	}
	logger.Info("partition bootstrap complete")

	// 5. Lease manager (CRITICAL: uses dedicated lease pool, not general pool)
	leaseStore := partition.NewLeaseStore(pools.Lease)
	manager := partition.NewManager(
		partition.ManagerConfig{
			TTL:           cfg.Lease.TTL,
			RenewInterval: cfg.Lease.RenewInterval,
			StartupDelay:  cfg.Cluster.StartupDelay,
			NodeID:        cfg.Cluster.NodeID,
		},
		leaseStore,
		bootstrapResult.Ring,
		logger,
	)
	if err := manager.Start(ctx); err != nil {
		_ = bootstrapResult.Node.Shutdown()
		pools.Close()
		logger.Error("lease manager start failed", "error", err)
		os.Exit(1)
	}
	logger.Info("lease manager started")

	// 6. API dependencies + router (general pool for repositories)
	ready := &atomic.Bool{}
	deps := api.NewDependencies(pools.General, cfg.DB.AppPartitionCount)
	deps.Ready = ready
	router := api.NewRouter(deps)

	// Debug endpoint (outside /v1, no auth -- per CONTEXT.md: protect via network policy).
	debugHandler := partition.DebugHandler(manager, bootstrapResult.Ring, &nodeCounter{node: bootstrapResult.Node})
	router.Get("/debug/leases", debugHandler)
	logger.Info("router ready")

	// 6.5 Materializer (data plane -- processes owned partitions)
	occRepo := repository.NewOccurrenceRepository(pools.General)
	jobRepo := repository.NewJobRepository(pools.General)
	materializer := scheduler.NewMaterializer(scheduler.MaterializerConfig{
		TickSize:         cfg.Scheduler.TickSize,
		BatchSize:        cfg.Scheduler.BatchSize,
		DefaultGraceMs:   cfg.Scheduler.MisfireGraceMs,
		MaxCatchupWindow: 24 * time.Hour,
	}, manager, occRepo, occRepo, jobRepo, pools.General, logger)

	go func() {
		if err := materializer.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("materializer error", "error", err)
		}
	}()
	logger.Info("materializer started")

	// 7. HTTP server
	srv := &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: router,
	}

	// 8. Signal handling
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	logger.Info("http server listening", "addr", cfg.Server.Addr)

	// Mark application as ready -- /ready now returns 200.
	ready.Store(true)
	logger.Info("application ready")

	// 9. Wait for signal + graceful shutdown (CONTEXT.md locked order)
	<-sigCh
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Shutdown order: HTTP server -> Materializer -> Lease manager -> Raft node -> pools
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}
	logger.Info("http server stopped")

	materializer.Stop()
	logger.Info("materializer stopped")

	if err := manager.Stop(shutdownCtx); err != nil {
		logger.Error("lease manager stop error", "error", err)
	}
	logger.Info("lease manager stopped")

	if err := bootstrapResult.Node.Shutdown(); err != nil {
		logger.Error("raft node shutdown error", "error", err)
	}
	logger.Info("raft node stopped")

	pools.Close()
	logger.Info("pools closed, shutdown complete")
}
