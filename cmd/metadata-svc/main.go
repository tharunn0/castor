package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"github.com/tharunn0/castor/internal/metadata/admin"
	"github.com/tharunn0/castor/internal/metadata/config"
	"github.com/tharunn0/castor/internal/metadata/consensus"
	"github.com/tharunn0/castor/internal/metadata/registry"
	"github.com/tharunn0/castor/internal/metadata/server"
	"github.com/tharunn0/castor/internal/metadata/store"
	metatelemetry "github.com/tharunn0/castor/internal/metadata/telemetry"
	"github.com/tharunn0/castor/internal/metadata/worker"
	"github.com/tharunn0/castor/internal/telemetry"
	"github.com/tharunn0/castor/internal/version"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	tel, err := telemetry.Init(ctx, "metadata-svc")
	if err != nil {
		slog.Error("failed to initialize telemetry", "error", err)
		return err
	}
	defer func() {
		if err := tel.ShutdownWithTimeout(5 * time.Second); err != nil {
			slog.Error("telemetry shutdown failed", "error", err)
		}
	}()

	logger := tel.Logger
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		logger.Error("invalid configuration", "error", err)
		return err
	}

	metaMetrics := metatelemetry.NewMetadataMetrics(cfg.NodeID, tel.Metrics)

	logger.Info("starting metadata service",
		"version", version.Version,
		"commit", version.Commit,
		"node_id", cfg.NodeID,
		"grpc_addr", cfg.GRPCAddr,
		"raft_addr", cfg.RaftAddr,
		"raft_advertise_addr", cfg.RaftAdvertiseAddr,
		"metrics_addr", cfg.MetricsAddr,
		"data_dir", cfg.DataDir,
		"bootstrap", cfg.RaftBootstrap,
		"admin_token_set", cfg.AdminToken != "",
	)

	badgerDir := filepath.Join(cfg.DataDir, "badger")
	dbStore, err := store.Open(badgerDir, false)
	if err != nil {
		logger.Error("failed to open metadata store", "error", err, "path", badgerDir)
		return err
	}

	fsm := consensus.NewFSM(dbStore, logger)
	raftNode, err := consensus.NewRaftNode(cfg, fsm,
		consensus.WithLogger(logger),
		consensus.WithMetrics(metaMetrics),
		consensus.WithTracer(tel.Tracer),
	)
	if err != nil {
		logger.Error("failed to initialize raft node", "error", err)
		_ = dbStore.Close()
		return err
	}

	nodeRegistry := registry.New()

	gcMetrics := worker.NewGCMetrics(tel.Metrics.Registry)
	gcWorker := worker.NewQuarantineGCWorker(
		dbStore,
		raftNode,
		worker.WithGCLogger(logger),
		worker.WithGCMetrics(gcMetrics),
	)

	healerMetrics := worker.NewHealerMetrics(tel.Metrics.Registry)
	healerWorker := worker.NewActiveReplicaHealer(
		dbStore,
		nodeRegistry,
		raftNode,
		worker.WithHealerLogger(logger),
		worker.WithHealerMetrics(healerMetrics),
	)

	coordinator := worker.NewLeaderCoordinator(
		raftNode,
		worker.WithWorkers(gcWorker, healerWorker),
		worker.WithLogger(logger),
	)
	if err := coordinator.Start(ctx); err != nil {
		logger.Error("failed to start leader coordinator", "error", err)
		_ = raftNode.Shutdown()
		_ = dbStore.Close()
		return err
	}

	metaServer := server.New(dbStore, raftNode,
		server.WithRegistry(nodeRegistry),
		server.WithRepairTrigger(healerWorker.TriggerRepair),
		server.WithLogger(logger),
		server.WithMetrics(metaMetrics),
		server.WithTracer(tel.Tracer),
	)
	grpcServer := grpc.NewServer(telemetry.ServerOption())
	castorv1.RegisterMetadataServiceServer(grpcServer, metaServer)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to bind gRPC port", "error", err, "addr", cfg.GRPCAddr)
		_ = coordinator.Stop()
		_ = raftNode.Shutdown()
		_ = dbStore.Close()
		return err
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", tel.Metrics.Handler)
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	admin.New(raftNode, dbStore, nodeRegistry, cfg.AdminToken, admin.WithLogger(logger)).Register(metricsMux)

	metricsServer := &http.Server{
		Addr:    cfg.MetricsAddr,
		Handler: metricsMux,
	}

	go func() {
		logger.Info("metadata HTTP metrics server listening", "addr", cfg.MetricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics HTTP server error", "error", err)
		}
	}()

	shutdownChan := make(chan os.Signal, 1)
	signal.Notify(shutdownChan, os.Interrupt, syscall.SIGTERM)

	serverErrChan := make(chan error, 1)
	go func() {
		logger.Info("metadata gRPC server listening", "addr", cfg.GRPCAddr)
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serverErrChan <- err
		}
	}()

	var serveErr error
	select {
	case sig := <-shutdownChan:
		logger.Info("shutting down metadata service", "signal", sig.String())
	case serveErr = <-serverErrChan:
		logger.Error("metadata gRPC server error", "error", serveErr)
	}

	grpcServer.GracefulStop()
	_ = coordinator.Stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("metrics HTTP server shutdown failed", "error", err)
	}

	if err := raftNode.Shutdown(); err != nil {
		logger.Error("error during raft shutdown", "error", err)
	}

	if err := dbStore.Close(); err != nil {
		logger.Error("error closing metadata store", "error", err)
	}

	if serveErr != nil {
		return serveErr
	}
	logger.Info("metadata service stopped cleanly")
	return nil
}
