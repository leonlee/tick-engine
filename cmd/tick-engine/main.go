package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tickengine/tick-engine/internal/api"
	"github.com/tickengine/tick-engine/internal/api/handler"
	"github.com/tickengine/tick-engine/internal/cluster"
	"github.com/tickengine/tick-engine/internal/config"
	"github.com/tickengine/tick-engine/internal/dispatch"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/scheduler"
	"github.com/tickengine/tick-engine/internal/service"
	"github.com/tickengine/tick-engine/internal/storage/postgres"
)

// nodeCounter adapts cluster.Node to the partition.MemberCounter interface.
type nodeCounter struct{ node *cluster.Node }

func (n *nodeCounter) MemberCount() int { return len(n.node.Members()) }

// dispatcherAdapter adapts the dispatch.Dispatcher to the scheduler.JobDispatcher interface.
// The materializer passes (ctx, job, handlerRef, retryConfig); the Dispatcher needs a DispatchRequest.
type dispatcherAdapter struct {
	d *dispatch.Dispatcher
}

func (a *dispatcherAdapter) Dispatch(ctx context.Context, job *domain.Job, handlerRef string, retryConfig json.RawMessage) {
	a.d.Dispatch(ctx, dispatch.DispatchRequest{
		Job:         job,
		RetryConfig: retryConfig,
		HandlerRef:  handlerRef,
	})
}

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
	// Reconfigure logger with configurable log level from config.
	var logLevel slog.Level
	switch cfg.Log.Level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	}
	logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)
	logger.Info("config loaded", "node_id", cfg.Cluster.NodeID)

	// 1.5 Metrics registry
	metricsRegistry := observability.NewRegistry()
	observability.RegisterMetrics(metricsRegistry)
	logger.Info("metrics registry initialized")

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

	// 6. Dispatcher (execution engine)
	jobRepo := repository.NewJobRepository(pools.General)
	runRepo := repository.NewRunRepository(pools.General)
	deadLetterRepo := repository.NewDeadLetterRepository(pools.General)

	dispatcher := dispatch.NewDispatcher(dispatch.DispatcherConfig{
		HeartbeatInterval:        cfg.Dispatcher.HeartbeatInterval,
		HeartbeatTimeout:         cfg.Dispatcher.HeartbeatTimeout,
		DefaultTimeoutMs:         cfg.Dispatcher.DefaultTimeoutMs,
		MaxConcurrentPerExecutor: cfg.Dispatcher.MaxConcurrentPerExecutor,
		DeadLetterRetentionDays:  cfg.Dispatcher.DeadLetterRetentionDays,
	}, jobRepo, runRepo, deadLetterRepo, pools.General, logger)
	// NOTE: No handlers registered yet in Phase 5 main.go.
	// Handlers are registered by application code that imports the tick-engine library.
	// Example: dispatcher.Register("my-handler", myHandler)
	logger.Info("dispatcher created")

	// 6.5 Recovery scanner (scans owned partitions for stale/orphaned jobs)
	recoveryScanner := dispatch.NewRecoveryScanner(
		jobRepo,
		dispatcher,
		cfg.Dispatcher.HeartbeatTimeout,
		cfg.Dispatcher.RecoveryBatchSize,
		logger,
	)

	recoveryCtx, cancelRecovery := context.WithCancel(ctx)
	go recoveryScanner.RunPeriodic(recoveryCtx, func() []int {
		partitions := manager.OwnedPartitions()
		ids := make([]int, len(partitions))
		for i, p := range partitions {
			ids[i] = p.PartitionID
		}
		return ids
	}, cfg.Dispatcher.RecoveryScanInterval)
	logger.Info("recovery scanner started")

	// 6.6 Two-tier time wheel system
	// DispatchQueue decouples wheel timing from executor availability.
	dispatchQueue := scheduler.NewDispatchQueue(cfg.Wheel.DispatchQueueDepth)

	// PromotionRepository implements PromotionStore, ScheduleStateChecker, and JobSkipper.
	promotionRepo := repository.NewPromotionRepository(pools.General)

	// WheelManager creates per-partition wheels, runs tick goroutines, and
	// performs dispatch-time DB re-checks before pushing to dispatch queue.
	wheelMgr := scheduler.NewWheelManager(scheduler.WheelManagerConfig{
		PromotionWindow:       cfg.Wheel.PromotionWindow,
		DispatchQueueDepth:    cfg.Wheel.DispatchQueueDepth,
		RebalanceGracePeriod:  cfg.Wheel.RebalanceGracePeriod,
		PromotionPollInterval: cfg.Wheel.PromotionPollInterval,
	}, manager, promotionRepo, promotionRepo, promotionRepo, dispatchQueue, recoveryScanner, logger)

	// Register WheelManager as partition change listener so it receives
	// OnPartitionAcquired/OnPartitionLost callbacks from the lease manager.
	manager.SetPartitionChangeListener(wheelMgr)

	// Dispatch queue drain goroutine: reads DispatchItems from the queue
	// and converts them to dispatch.DispatchRequest for the Dispatcher.
	go func() {
		for item := range dispatchQueue.Chan() {
			dispatcher.Dispatch(ctx, dispatch.DispatchRequest{
				Job:         item.Job,
				RetryConfig: item.RetryConfig,
				HandlerRef:  item.HandlerRef,
			})
		}
	}()
	logger.Info("wheel manager created, dispatch queue drain started")

	// 7. API dependencies + router (general pool for repositories)
	ready := &atomic.Bool{}
	deps := api.NewDependencies(pools.General, cfg.DB.AppPartitionCount)
	deps.Ready = ready
	router := api.NewRouter(deps)

	// Debug endpoint (outside /v1, no auth -- per CONTEXT.md: protect via network policy).
	debugHandler := partition.DebugHandler(manager, bootstrapResult.Ring, &nodeCounter{node: bootstrapResult.Node})
	router.Get("/debug/leases", debugHandler)

	// Dead-letter API endpoints (under /v1 with tenant middleware).
	scheduleRepo := repository.NewScheduleRepository(pools.General)
	deadLetterService := service.NewDeadLetterService(deadLetterRepo, jobRepo, scheduleRepo, pools.General, logger)
	deadLetterHandler := handler.NewDeadLetterHandler(deadLetterService, logger)
	api.RegisterDeadLetterRoutes(router, deadLetterHandler, deps)
	logger.Info("router ready")

	// 7.5 Materializer (data plane -- processes owned partitions)
	// Phase 7: Materializer notifies wheelMgr (PromoterNotifier) after job creation.
	// Jobs flow: materializer -> DB -> promoter -> wheel -> dispatch queue -> dispatcher.
	occRepo := repository.NewOccurrenceRepository(pools.General)
	materializer := scheduler.NewMaterializer(scheduler.MaterializerConfig{
		TickSize:         cfg.Scheduler.TickSize,
		BatchSize:        cfg.Scheduler.BatchSize,
		DefaultGraceMs:   cfg.Scheduler.MisfireGraceMs,
		MaxCatchupWindow: 24 * time.Hour,
	}, manager, occRepo, occRepo, jobRepo, pools.General, &dispatcherAdapter{d: dispatcher}, wheelMgr, logger)

	go func() {
		if err := materializer.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("materializer error", "error", err)
		}
	}()
	logger.Info("materializer started")

	// 7.6 Ops server (metrics, healthz, readyz on separate port)
	opsServer := observability.NewOpsServer(cfg.Ops.Addr, metricsRegistry, ready)
	go func() {
		if err := opsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("ops server error", "error", err)
		}
	}()
	logger.Info("ops server listening", "addr", cfg.Ops.Addr)

	// 8. HTTP server
	srv := &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: router,
	}

	// 9. Signal handling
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

	// 10. Wait for signal + graceful shutdown
	// Order: HTTP -> Ops -> Materializer -> WheelManager -> (drain dispatch queue) -> Dispatcher -> Recovery Scanner -> Lease Manager -> Raft -> Pools
	<-sigCh
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Stop HTTP server first (stop accepting new requests).
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}
	logger.Info("http server stopped")

	// Stop ops server.
	if err := opsServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("ops server shutdown error", "error", err)
	}
	logger.Info("ops server stopped")

	// Stop Materializer (stop producing new jobs).
	materializer.Stop()
	logger.Info("materializer stopped")

	// Stop WheelManager (stops all tick goroutines, closes dispatch queue).
	// Must stop before Dispatcher so all queued items are drained.
	wheelMgr.Stop(shutdownCtx)
	logger.Info("wheel manager stopped")

	// Stop Dispatcher (drain in-flight jobs, cancel active contexts).
	dispatcher.Stop(shutdownCtx)
	logger.Info("dispatcher stopped")

	// Stop Recovery Scanner.
	cancelRecovery()
	logger.Info("recovery scanner stopped")

	// Stop Lease Manager.
	if err := manager.Stop(shutdownCtx); err != nil {
		logger.Error("lease manager stop error", "error", err)
	}
	logger.Info("lease manager stopped")

	// Shutdown Raft node.
	if err := bootstrapResult.Node.Shutdown(); err != nil {
		logger.Error("raft node shutdown error", "error", err)
	}
	logger.Info("raft node stopped")

	// Close pools last.
	pools.Close()
	logger.Info("pools closed, shutdown complete")
}
