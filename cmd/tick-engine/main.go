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
	"github.com/tickengine/tick-engine/internal/backpressure"
	"github.com/tickengine/tick-engine/internal/cluster"
	"github.com/tickengine/tick-engine/internal/config"
	"github.com/tickengine/tick-engine/internal/control"
	"github.com/tickengine/tick-engine/internal/dag"
	"github.com/tickengine/tick-engine/internal/dispatch"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/retention"
	"github.com/tickengine/tick-engine/internal/scheduler"
	"github.com/tickengine/tick-engine/internal/service"
	"github.com/tickengine/tick-engine/internal/storage/postgres"
	"github.com/tickengine/tick-engine/internal/wsconn"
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

// wsResultHandler bridges WebSocket executor results to the dispatch layer's
// DB persistence path. It implements wsconn.ResultHandler.
type wsResultHandler struct {
	jobStore       dispatch.JobStore
	txPool         dispatch.TxBeginner
	completionHook dispatch.CompletionHook          // nil-safe: set after construction
	depthTracker   *backpressure.QueueDepthTracker // nil-safe: raw gauge fallback
	logger         *slog.Logger
}

func (h *wsResultHandler) HandleResult(ctx context.Context, result *wsconn.ResultMessage) error {
	tx, err := h.txPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if result.Status == "succeeded" {
		if err := h.jobStore.CompleteJob(ctx, tx, result.JobID, result.ScheduleID); err != nil {
			return err
		}
	} else {
		if err := h.jobStore.FailJob(ctx, tx, result.JobID, result.ScheduleID); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	// Decrement queue depth gauge (matches materializer increment).
	// Use depthTracker for atomic counter consistency when available;
	// fall back to raw gauge decrement (preserving pre-Phase 13 behavior).
	if h.depthTracker != nil {
		h.depthTracker.Dec(result.TenantID)
	} else {
		observability.QueueDepth.WithLabelValues(result.TenantID).Dec()
	}

	// Notify DAG resolver of WebSocket result completion.
	if h.completionHook != nil {
		finalState := domain.JobStateSucceeded
		if result.Status != "succeeded" {
			finalState = domain.JobStateFailed
		}
		if err := h.completionHook.OnJobCompleted(ctx, result.JobID, result.ScheduleID, result.TenantID, finalState); err != nil {
			h.logger.Error("completion hook failed on ws result",
				"job_id", result.JobID,
				"error", err,
			)
		}
	}

	h.logger.Debug("ws result persisted",
		"job_id", result.JobID,
		"status", result.Status,
	)
	return nil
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

	// 1.6 Backpressure subsystem (optional -- controlled by TICK_BP_ENABLED)
	var (
		depthTracker *backpressure.QueueDepthTracker
		bpMonitor    *backpressure.BackpressureMonitor
	)
	if config.BPEnabled() {
		bpCfg := config.ApplyBPEnvOverrides(cfg.Backpressure, logger)
		if err := bpCfg.Validate(); err != nil {
			logger.Error("backpressure config validation failed", "error", err)
			os.Exit(1)
		}
		depthTracker = backpressure.NewQueueDepthTracker()
		bpMonitor = backpressure.NewBackpressureMonitor(bpCfg, depthTracker, nil, logger)
		logger.Info("backpressure enabled",
			"high_water", bpCfg.PerTenantHighWater,
			"low_water", bpCfg.PerTenantLowWater,
			"global_ceiling", bpCfg.GlobalCeiling,
			"min_hold_time", bpCfg.MinHoldTime,
		)
	} else {
		logger.Info("backpressure disabled (TICK_BP_ENABLED=false)")
	}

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

	// 6.4 DAG dependency resolution wiring
	depRepo := repository.NewPgJobDependencyRepository(pools.General)
	jobStateUpdater := repository.NewJobStateUpdater(pools.General)

	depResolver := dag.NewDependencyResolver(
		depRepo,         // DependencyStore
		jobStateUpdater, // JobStateUpdater
		pools.General,   // TxBeginner
		cfg.DAG.MaxCascadeDepth,
		logger,
	)

	// Set DAG completion hook on Dispatcher (handleSuccess, handleDeadLetter).
	dispatcher.SetCompletionHook(depResolver)
	logger.Info("DAG resolver created and wired to dispatcher")

	// 6.5 Recovery scanner (scans owned partitions for stale/orphaned jobs)
	retryConfigLoader := repository.NewScheduleRetryConfigLoader(pools.General)
	recoveryScanner := dispatch.NewRecoveryScanner(
		jobRepo,
		dispatcher,
		retryConfigLoader,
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

	logger.Info("wheel manager created")

	// 6.7 WebSocket ExecutorHub
	var tokenValidator wsconn.TokenValidator
	if cfg.WebSocket.AuthToken != "" {
		tokenValidator = wsconn.NewStaticTokenValidator(cfg.WebSocket.AuthToken)
	}

	resultHandler := &wsResultHandler{
		jobStore:       jobRepo,
		txPool:         pools.General,
		completionHook: depResolver,   // DAG resolution on WS results
		depthTracker:   depthTracker,  // nil when BP disabled
		logger:         logger,
	}

	executorHub := wsconn.NewExecutorHub(wsconn.HubConfig{
		PingInterval:    cfg.WebSocket.PingInterval,
		PongTimeout:     cfg.WebSocket.PongTimeout,
		HintAckTimeout:  cfg.WebSocket.HintAckTimeout,
		GracePeriod:     cfg.WebSocket.GracePeriod,
		SendChannelSize: cfg.WebSocket.SendChannelSize,
		MaxMessageSize:  cfg.WebSocket.MaxMessageSize,
		ReadBufferSize:  cfg.WebSocket.ReadBufferSize,
		WriteBufferSize: cfg.WebSocket.WriteBufferSize,
	}, tokenValidator, resultHandler, logger)

	go executorHub.Run(ctx)

	// WebSocket HTTP listener on separate port.
	wsMux := http.NewServeMux()
	wsMux.HandleFunc("/ws", executorHub.HandleUpgrade)
	wsServer := &http.Server{Addr: cfg.WebSocket.Addr, Handler: wsMux}
	go func() {
		if err := wsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("websocket server error", "error", err)
		}
	}()
	logger.Info("websocket server listening", "addr", cfg.WebSocket.Addr)

	// Dispatch queue drain goroutine: reads DispatchItems from the queue
	// and routes hints through ExecutorHub. Falls back to in-process
	// dispatcher when no WebSocket executor is available.
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for item := range dispatchQueue.Chan() {
			hint := &wsconn.HintMessage{
				HintID:        domain.NewID().String(),
				JobID:         item.Job.ID.String(),
				ScheduleID:    item.Job.ScheduleID.String(),
				ScheduledTime: item.Job.ScheduledTime.Format(time.RFC3339),
				TenantID:      item.Job.TenantID.String(),
			}
			if err := executorHub.DispatchHint(hint); err != nil {
				// No executor available: fall back to in-process dispatcher.
				logger.Debug("no ws executor, using in-process dispatch",
					"job_id", item.Job.ID.String(),
					"reason", err,
				)
				dispatcher.Dispatch(ctx, dispatch.DispatchRequest{
					Job:         item.Job,
					RetryConfig: item.RetryConfig,
					HandlerRef:  item.HandlerRef,
				})
			}
		}
	}()
	logger.Info("dispatch queue drain started")

	// 6.8 DAG timeout sweep goroutine
	depSweep := dag.NewDepTimeoutSweep(
		depRepo,                                       // SweepStore
		jobStateUpdater,                               // JobStateUpdater
		pools.General,                                 // TxBeginner
		cfg.DAG.DepTimeoutDefault.Milliseconds(),      // default timeout in ms
		cfg.DAG.SweepInterval,                         // sweep interval
		30*time.Second,                                // shutdown timeout
		depResolver,                                   // CompletionHook for cascading
		logger,
	)

	go depSweep.Run(ctx)
	logger.Info("DAG timeout sweep started",
		"interval", cfg.DAG.SweepInterval,
		"timeout_default", cfg.DAG.DepTimeoutDefault,
	)

	// 6.9 Data retention reaper
	reaperStore := retention.NewPgReaperStore(pools.General)
	reaper := retention.NewReaper(retention.ReaperConfig{
		PurgeInterval:      cfg.Retention.PurgeInterval,
		BatchSize:          cfg.Retention.BatchSize,
		MaxBatchesPerCycle: cfg.Retention.MaxBatchesPerCycle,
		BatchSleepMs:       cfg.Retention.BatchSleepMs,
		JobTTL:             cfg.Retention.JobTTL,
		DeadLetterTTL:      cfg.Retention.DeadLetterTTL,
		AuditLogTTL:        cfg.Retention.AuditLogTTL,
		NodeID:             cfg.Cluster.NodeID,
		LeaseTTL:           cfg.Lease.TTL,
		ShutdownTimeout:    30 * time.Second,
	}, reaperStore, leaseStore, logger)

	go reaper.Run(ctx)
	logger.Info("retention reaper started",
		"purge_interval", cfg.Retention.PurgeInterval,
		"job_ttl", cfg.Retention.JobTTL,
		"dead_letter_ttl", cfg.Retention.DeadLetterTTL,
		"audit_log_ttl", cfg.Retention.AuditLogTTL,
	)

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

	// History API endpoints (under /v1 with tenant middleware).
	historyRepo := repository.NewHistoryRepository(pools.General)
	historyService := service.NewHistoryService(historyRepo, runRepo, logger)
	historyHandler := handler.NewHistoryHandler(historyService, logger)
	api.RegisterHistoryRoutes(router, historyHandler, deps)
	logger.Info("history API routes registered")

	// 7.7 Control plane wiring.
	commandService := control.NewCommandService(executorHub, time.Duration(cfg.Control.DefaultTTLSeconds)*time.Second, logger)
	commandService.SetForceResolver(depResolver) // DAG force-resolve via control plane
	controlHandler := control.NewControlHandler(commandService, logger)
	control.RegisterControlRoutes(router, controlHandler)
	logger.Info("control plane routes registered")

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
	}, manager, occRepo, occRepo, jobRepo, pools.General, &dispatcherAdapter{d: dispatcher}, wheelMgr, bpMonitor, depthTracker, logger)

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
	// Order: HTTP -> Ops -> Materializer -> WheelManager -> WS Server -> ExecutorHub -> Dispatcher -> DAG Sweep -> Recovery Scanner -> Lease Manager -> Raft -> Pools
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

	// Wait for drain goroutine to complete with configurable timeout.
	select {
	case <-drainDone:
		logger.Info("dispatch queue drain completed")
	case <-time.After(cfg.Wheel.DrainTimeout):
		logger.Warn("dispatch queue drain timed out, proceeding with shutdown",
			"timeout", cfg.Wheel.DrainTimeout.String(),
		)
	}

	// Stop WebSocket server (stop accepting new connections).
	if err := wsServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("websocket server shutdown error", "error", err)
	}
	logger.Info("websocket server stopped")

	// Stop ExecutorHub (close all connections, wait for in-flight acks).
	executorHub.Stop()
	logger.Info("executor hub stopped")

	// Stop Dispatcher (drain in-flight jobs, cancel active contexts).
	dispatcher.Stop(shutdownCtx)
	logger.Info("dispatcher stopped")

	// Stop DAG timeout sweep (after dispatcher so it can process final cascades).
	if err := depSweep.Shutdown(); err != nil {
		logger.Error("DAG timeout sweep shutdown error", "error", err)
	}
	logger.Info("DAG timeout sweep stopped")

	// Stop retention reaper (after dispatcher, before lease manager).
	if err := reaper.Shutdown(); err != nil {
		logger.Error("retention reaper shutdown error", "error", err)
	}
	logger.Info("retention reaper stopped")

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
