package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/broker"
	"github.com/alihojaty/reliable-deposit-processor/pkg/config"
	"github.com/alihojaty/reliable-deposit-processor/pkg/logger"
	"github.com/alihojaty/reliable-deposit-processor/pkg/metricsx"
	depositv1 "github.com/alihojaty/reliable-deposit-processor/pkg/pb/deposit/v1"
	"github.com/alihojaty/reliable-deposit-processor/pkg/tlscfg"
	"github.com/alihojaty/reliable-deposit-processor/services/publisher/internal/generator"
	"github.com/alihojaty/reliable-deposit-processor/services/publisher/internal/grpcserver"
	"github.com/alihojaty/reliable-deposit-processor/services/publisher/internal/healthmgr"
	"github.com/alihojaty/reliable-deposit-processor/services/publisher/internal/metrics"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	baseLog, err := logger.New(cfg.LogLevel)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "publisher-local"
	}
	log := baseLog.With(
		zap.String("service", "publisher"),
		zap.String("instance_id", hostname),
	)

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// Single source of truth for /livez, /readyz, gRPC Health, /stats, and Prometheus health gauges
	healthMgr := healthmgr.NewManager(hostname, cfg.ForceUnhealthy, log)

	promReg := metricsx.NewRegistry("publisher", nil, "")
	pubMetrics := metrics.NewPublisherMetrics(promReg, healthMgr)
	healthMgr.AttachMetrics(pubMetrics)
	metricsSrv := metricsx.StartServer(cfg.MetricsPort, promReg, log)

	httpHealthSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.PublisherHealthPort),
		Handler:           healthMgr.NewHTTPHandler(),
		ReadHeaderTimeout: 3 * time.Second,
	}
	go func() {
		log.Info("Publisher HTTP health & stats server listening",
			zap.Int("health_port", cfg.PublisherHealthPort),
			zap.Int("metrics_port", cfg.MetricsPort),
		)
		if err := httpHealthSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("Publisher HTTP health server stopped with error", zap.Error(err))
			healthMgr.SetDraining()
			stopSignals()
		}
	}()

	natsAuth := broker.AuthOptions(cfg.NatsUser, cfg.NatsPassword)
	if len(natsAuth) == 0 {
		log.Warn("NATS_USER is not configured; connecting to NATS anonymously (local development only)")
	}
	natsBroker, err := broker.NewNATSBroker(sigCtx, cfg.NatsURL, log, natsAuth...)
	if err != nil {
		log.Fatal("Failed to initialize NATS JetStream broker", zap.Error(err))
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.PublisherGRPCPort))
	if err != nil {
		natsBroker.Close()
		log.Fatal("Failed to listen on gRPC port", zap.Int("port", cfg.PublisherGRPCPort), zap.Error(err))
	}

	var serverOpts []grpc.ServerOption
	serverOpts = append(serverOpts,
		grpcserver.UnaryInterceptors(log, pubMetrics.GRPCServerMetrics.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(pubMetrics.GRPCServerMetrics.StreamServerInterceptor()),
		grpc.InitialWindowSize(4*1024*1024),
		grpc.InitialConnWindowSize(16*1024*1024),
		grpc.WriteBufferSize(256*1024),
		grpc.ReadBufferSize(256*1024),
		grpc.MaxConcurrentStreams(4096),
	)

	if cfg.MTLSEnabled {
		creds, err := tlscfg.ServerTransportCredentials(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSCAFile)
		if err != nil {
			_ = lis.Close()
			natsBroker.Close()
			log.Fatal("Failed to configure publisher mTLS credentials", zap.Error(err))
		}
		serverOpts = append(serverOpts, grpc.Creds(creds))
	} else {
		log.Warn("MTLS_ENABLED=false: the publisher gRPC port accepts plaintext, unauthenticated deposits (local development only)")
	}

	grpcSrv := grpc.NewServer(serverOpts...)
	pubGRPC := grpcserver.NewServerWithMetrics(natsBroker, log, healthMgr, pubMetrics)

	// Durable, cross-replica Idempotency-Key -> payload binding (NATS KV). Without it a reused key
	// with a different payload could only be caught by the replica that saw the first request.
	idemCtx, idemCancel := context.WithTimeout(sigCtx, 15*time.Second)
	idemStore, err := natsBroker.EnsureIdempotencyStore(idemCtx, cfg.IdempotencyKeyTTL)
	idemCancel()
	if err != nil {
		_ = lis.Close()
		natsBroker.Close()
		log.Fatal("Failed to provision the durable idempotency store", zap.Error(err))
	}
	pubGRPC.SetIdempotencyStore(idemStore)
	depositv1.RegisterDepositPublisherServiceServer(grpcSrv, pubGRPC)

	// Register unified HealthManager as the gRPC HealthServer
	grpc_health_v1.RegisterHealthServer(grpcSrv, healthMgr)
	pubMetrics.GRPCServerMetrics.InitializeMetrics(grpcSrv)

	go func() {
		log.Info("Publisher gRPC server listening",
			zap.Int("grpc_port", cfg.PublisherGRPCPort),
			zap.Int("health_port", cfg.PublisherHealthPort),
			zap.Int("metrics_port", cfg.MetricsPort),
			zap.Duration("drain_delay", cfg.DrainDelay),
			zap.Duration("shutdown_timeout", cfg.ShutdownTimeout),
			zap.Bool("mtls_enabled", cfg.MTLSEnabled),
		)
		if err := grpcSrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Error("gRPC server stopped with error; triggering shutdown", zap.Error(err))
			healthMgr.SetDraining()
			stopSignals()
		}
	}()

	// Mark ready only AFTER gRPC listener is active and serving
	healthMgr.SetNATSConnected(natsBroker.IsConnected())

	// Background NATS connectivity monitor updating the single HealthManager
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sigCtx.Done():
				return
			case <-ticker.C:
				healthMgr.SetNATSConnected(natsBroker.IsConnected())
			}
		}
	}()

	// Periodic 10-second stats log line with instance_id and processed_requests
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sigCtx.Done():
				return
			case <-ticker.C:
				snap := healthMgr.GetSnapshot()
				log.Info("Publisher instance periodic stats report",
					zap.Uint64("processed_requests", snap.ProcessedRequests),
					zap.Int64("in_flight_requests", snap.InFlightRequests),
					zap.String("health_status", snap.Status),
				)
			}
		}
	}()

	// The simulated generator publishes random deposits that are credited to real balances, and
	// its control subject can switch it on remotely. It only exists when explicitly allowed.
	switch {
	case cfg.AllowSimulatedDeposits:
		log.Warn("Simulated deposit generator is ALLOWED (ALLOW_SIMULATED_DEPOSITS=true); never enable this against a real ledger")
		pub := generator.NewPublisher(natsBroker, cfg.PublishInterval, cfg.PublishEnabled, log)
		pub.StartControlListener(sigCtx, cfg.NatsURL, natsAuth...)
		go pub.Start(sigCtx)
	case cfg.PublishEnabled:
		log.Warn("PUBLISH_ENABLED=true ignored: the simulated deposit generator requires ALLOW_SIMULATED_DEPOSITS=true")
	default:
		log.Info("Simulated deposit generator is disabled")
	}

	// =========================================================================
	// EXACT 6-STEP ORDERED GRACEFUL SHUTDOWN (+ METRICS SERVER LAST)
	// =========================================================================

	// Step 1: SIGTERM arrives and is logged
	<-sigCtx.Done()
	sigTime := time.Now().UTC()
	log.Info("STEP 1/6: SIGTERM received; initiating ordered graceful shutdown",
		zap.Time("sigterm_at", sigTime),
		zap.Duration("drain_delay", cfg.DrainDelay),
		zap.Duration("shutdown_timeout", cfg.ShutdownTimeout),
	)

	// Step 2: Health status becomes unhealthy (both HTTP /livez, /readyz and gRPC health)
	healthMgr.SetDraining()
	unhealthyTime := time.Now().UTC()
	log.Info("STEP 2/6: Health status set to UNHEALTHY across HTTP (/livez, /readyz -> 503) and gRPC (NOT_SERVING)",
		zap.Time("unhealthy_at", unhealthyTime),
	)

	// Step 3: Continue normal operation for DRAIN_DELAY (incoming requests are still accepted & processed)
	if cfg.DrainDelay > 0 {
		log.Info("STEP 3/6: Entering DRAIN_DELAY window; continuing to accept and process in-flight/arriving requests",
			zap.Duration("drain_delay", cfg.DrainDelay),
		)
		time.Sleep(cfg.DrainDelay)
	}
	snapAfterDrain := healthMgr.GetSnapshot()
	log.Info("STEP 3/6 COMPLETE: DRAIN_DELAY elapsed",
		zap.String("last_request_received_at", snapAfterDrain.LastRequestReceivedAt),
		zap.String("last_request_completed_at", snapAfterDrain.LastRequestCompletedAt),
		zap.Int64("in_flight_requests", snapAfterDrain.InFlightRequests),
		zap.Uint64("processed_requests_total", snapAfterDrain.ProcessedRequests),
	)

	// Step 4: GracefulStop — stop accepting new requests and wait up to SHUTDOWN_TIMEOUT for in-flight RPCs
	gracefulStart := time.Now().UTC()
	log.Info("STEP 4/6: Starting gRPC GracefulStop; rejecting new connections and draining in-flight RPCs",
		zap.Time("graceful_stop_started_at", gracefulStart),
		zap.Int64("in_flight_at_start", snapAfterDrain.InFlightRequests),
	)
	healthMgr.CloseWatchers()

	stopped := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		snapAfterStop := healthMgr.GetSnapshot()
		log.Info("STEP 4/6 COMPLETE: gRPC server stopped gracefully; all in-flight requests finished",
			zap.Time("graceful_stop_completed_at", time.Now().UTC()),
			zap.String("last_request_received_at", snapAfterStop.LastRequestReceivedAt),
			zap.String("last_request_completed_at", snapAfterStop.LastRequestCompletedAt),
			zap.Uint64("processed_requests_total", snapAfterStop.ProcessedRequests),
		)
	case <-time.After(cfg.ShutdownTimeout):
		log.Warn("STEP 4/6 TIMEOUT: gRPC GracefulStop timed out; forcing Stop()",
			zap.Duration("shutdown_timeout", cfg.ShutdownTimeout),
		)
		grpcSrv.Stop()
	}

	// Step 5: Close NATS connection
	log.Info("STEP 5/6: Closing NATS JetStream broker connection")
	natsBroker.Close()
	log.Info("STEP 5/6 COMPLETE: NATS connection closed",
		zap.Time("nats_closed_at", time.Now().UTC()),
	)

	// Stop auxiliary HTTP health server
	httpCtx, httpCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = httpHealthSrv.Shutdown(httpCtx)
	httpCancel()

	// Shut down Prometheus metrics server LAST
	metricsCtx, metricsCancel := context.WithTimeout(context.Background(), 2*time.Second)
	metricsSrv.Shutdown(metricsCtx)
	metricsCancel()

	// Step 6: Process exits cleanly
	finalSnap := healthMgr.GetSnapshot()
	log.Info("STEP 6/6: Publisher process exiting cleanly",
		zap.Time("exit_at", time.Now().UTC()),
		zap.Uint64("final_processed_requests", finalSnap.ProcessedRequests),
		zap.String("last_request_received_at", finalSnap.LastRequestReceivedAt),
		zap.String("last_request_completed_at", finalSnap.LastRequestCompletedAt),
	)
	_ = log.Sync()
}
