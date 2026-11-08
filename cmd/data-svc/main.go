package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"github.com/tharunn0/castor/internal/data/admin"
	"github.com/tharunn0/castor/internal/data/config"
	"github.com/tharunn0/castor/internal/data/heartbeat"
	"github.com/tharunn0/castor/internal/data/server"
	"github.com/tharunn0/castor/internal/data/storage"
	datatelemetry "github.com/tharunn0/castor/internal/data/telemetry"
	"github.com/tharunn0/castor/internal/telemetry"
	"github.com/tharunn0/castor/internal/version"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

const maxChunkSize = 4 << 20

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	tel, err := telemetry.Init(ctx, "data-svc")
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

	dataMetrics := datatelemetry.NewDataMetrics(cfg.NodeId, tel.Metrics)

	logger.Info("starting data service",
		"version", version.Version,
		"commit", version.Commit,
		"node_id", cfg.NodeId,
		"grpc_addr", cfg.GRPCAddr,
		"metrics_addr", cfg.MetricsAddr,
		"data_dir", cfg.DataDir,
		"zone", cfg.Zone,
		"admin_token_set", cfg.AdminToken != "",
	)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to bind gRPC port", "error", err, "addr", cfg.GRPCAddr)
		return err
	}

	store, err := storage.New(cfg.DataDir, maxChunkSize,
		storage.WithLogger(logger),
		storage.WithMetrics(dataMetrics),
	)
	if err != nil {
		logger.Error("failed to initialize storage", "error", err, "dir", cfg.DataDir)
		return err
	}

	_ = store.UpdateCapacityMetrics(dataMetrics)

	// Seeded before the gRPC server starts so no write races the initial count.
	seedStart := time.Now()
	if err := store.SeedCounters(ctx); err != nil {
		logger.Warn("failed to seed chunk counters; heartbeats will under-report", "error", err)
	} else {
		logger.Info("chunk counters seeded",
			"chunk_count", store.ChunkCount(),
			"staging_files", store.StagingFiles(),
			"duration_ms", time.Since(seedStart).Milliseconds(),
		)
	}

	syncer := heartbeat.NewSyncer(cfg, store, heartbeat.WithLogger(logger))
	syncer.Start(ctx)

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithFilter(func(info *stats.RPCTagInfo) bool {
				return info == nil || info.FullMethodName != "/castor.v1.DataService/HealthCheck"
			}),
		)),
	)
	dataServer := server.New(store, cfg,
		server.WithLogger(logger),
		server.WithMetrics(dataMetrics),
	)
	castorv1.RegisterDataServiceServer(grpcServer, dataServer)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", tel.Metrics.Handler)
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	admin.New(store, admin.NodeInfo{NodeID: cfg.NodeId, AdvertiseAddr: cfg.AdvertiseAddr}, cfg.AdminToken,
		admin.WithLogger(logger),
	).Register(metricsMux)

	metricsServer := &http.Server{
		Addr:    cfg.MetricsAddr,
		Handler: metricsMux,
	}

	go func() {
		logger.Info("data HTTP metrics server listening", "addr", cfg.MetricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics HTTP server error", "error", err)
		}
	}()

	shutdownChan := make(chan os.Signal, 1)
	signal.Notify(shutdownChan, os.Interrupt, syscall.SIGTERM)

	serverErrChan := make(chan error, 1)
	go func() {
		logger.Info("data gRPC server listening", "addr", cfg.GRPCAddr)
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serverErrChan <- err
		}
	}()

	var serveErr error
	select {
	case sig := <-shutdownChan:
		logger.Info("shutting down data service", "signal", sig.String())
	case serveErr = <-serverErrChan:
		logger.Error("data gRPC server error", "error", serveErr)
	}

	_ = syncer.Stop()
	grpcServer.GracefulStop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("metrics HTTP server shutdown failed", "error", err)
	}

	if serveErr != nil {
		return serveErr
	}
	logger.Info("data service stopped cleanly")
	return nil
}
