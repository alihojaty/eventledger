package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/config"
	"github.com/alihojaty/reliable-deposit-processor/pkg/logger"
	"github.com/alihojaty/reliable-deposit-processor/pkg/metricsx"
	depositv1 "github.com/alihojaty/reliable-deposit-processor/pkg/pb/deposit/v1"
	"github.com/alihojaty/reliable-deposit-processor/pkg/tlscfg"
	"github.com/alihojaty/reliable-deposit-processor/services/gateway/internal/discovery"
	"github.com/alihojaty/reliable-deposit-processor/services/gateway/internal/handler"
	"github.com/alihojaty/reliable-deposit-processor/services/gateway/internal/metrics"
	"github.com/alihojaty/reliable-deposit-processor/services/gateway/internal/ratelimit"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/health" // Enables gRPC client-side Health.Watch load balancing
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
)

const (
	grpcServiceConfigJSON = `{
	"loadBalancingConfig": [{"round_robin": {}}],
	"healthCheckConfig": {"serviceName": ""}
}`
	grpcClientPoolSize = 4
)

type multiPublisherClient struct {
	clients []depositv1.DepositPublisherServiceClient
	idx     atomic.Uint64
}

func (m *multiPublisherClient) PublishDeposit(
	ctx context.Context,
	in *depositv1.PublishDepositRequest,
	opts ...grpc.CallOption,
) (*depositv1.PublishDepositResponse, error) {
	n := m.idx.Add(1)
	return m.clients[n%uint64(len(m.clients))].PublishDeposit(ctx, in, opts...)
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to load configuration: %v\n", err)
		os.Exit(1)
	}
	if cfg.APIKey == "" {
		_, _ = fmt.Fprintln(os.Stderr, "API_KEY or API_KEY_FILE is required and must not be empty")
		os.Exit(1)
	}

	baseLog, err := logger.New(cfg.LogLevel)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "gateway-local"
	}
	log := baseLog.With(
		zap.String("service", "gateway"),
		zap.String("instance_id", hostname),
	)

	promReg := metricsx.NewRegistry("gateway", nil, "")
	gwMetrics := metrics.NewGatewayMetrics(promReg)
	metricsSrv := metricsx.StartServer(cfg.MetricsPort, promReg, log)

	dnsBuilder := discovery.NewBuilder(cfg.DNSRefreshInterval, log, func(count int) {
		gwMetrics.PublisherEndpoints.Set(float64(count))
	})
	resolver.Register(dnsBuilder)

	var gwHandler *handler.GatewayHandler

	dialOpts := []grpc.DialOption{
		grpc.WithDefaultServiceConfig(grpcServiceConfigJSON),
		grpc.WithInitialWindowSize(4 * 1024 * 1024),
		grpc.WithInitialConnWindowSize(16 * 1024 * 1024),
		grpc.WithWriteBufferSize(256 * 1024),
		grpc.WithReadBufferSize(256 * 1024),
		grpc.WithChainUnaryInterceptor(
			gwMetrics.GRPCClientMetrics.UnaryClientInterceptor(),
			handler.RetryUnavailableInterceptor(
				cfg.GRPCMaxAttempts,
				cfg.GRPCRetryBackoff,
				func() {
					if gwHandler != nil {
						gwHandler.IncGRPCRetry()
					}
				},
				log,
			),
		),
		grpc.WithChainStreamInterceptor(
			gwMetrics.GRPCClientMetrics.StreamClientInterceptor(),
		),
	}

	if cfg.MTLSEnabled {
		creds, err := tlscfg.ClientTransportCredentials(
			cfg.TLSCertFile,
			cfg.TLSKeyFile,
			cfg.TLSCAFile,
		)
		if err != nil {
			log.Fatal("Failed to configure gateway mTLS credentials", zap.Error(err))
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(creds))
	} else {
		log.Warn("MTLS_ENABLED=false: gRPC to the publisher is plaintext and unauthenticated (local development only)")
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	targetAddr := cfg.PublisherGRPCAddr
	if !strings.Contains(targetAddr, "://") {
		targetAddr = fmt.Sprintf("swarmdns:///%s", targetAddr)
	}

	conns := make([]*grpc.ClientConn, 0, grpcClientPoolSize)
	pubClients := make([]depositv1.DepositPublisherServiceClient, 0, grpcClientPoolSize)

	for i := 0; i < grpcClientPoolSize; i++ {
		c, err := grpc.NewClient(targetAddr, dialOpts...)
		if err != nil {
			for _, existing := range conns {
				_ = existing.Close()
			}
			log.Fatal("Failed to create gRPC client connection", zap.Int("conn_idx", i), zap.Error(err))
		}
		conns = append(conns, c)
		pubClients = append(pubClients, depositv1.NewDepositPublisherServiceClient(c))
	}

	pubClient := &multiPublisherClient{clients: pubClients}
	healthClient := grpc_health_v1.NewHealthClient(conns[0])
	limiter := ratelimit.NewKeyRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst)

	gwHandler = handler.NewGatewayHandler(
		pubClient,
		healthClient,
		cfg.APIKey,
		cfg.RequestTimeout,
		log,
		handler.WithRateLimiter(limiter),
		handler.WithMTLSEnabled(cfg.MTLSEnabled),
		handler.WithMetrics(gwMetrics),
		handler.WithTrustedProxies(cfg.GatewayTrustedProxies),
		handler.WithAuthFailureLimit(cfg.AuthFailureRPS, cfg.AuthFailureBurst),
	)

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.GatewayPort),
		Handler:           gwHandler.NewRouter(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      cfg.RequestTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	httpsEnabled := cfg.GatewayTLSCertFile != ""
	if httpsEnabled {
		tlsCfg, err := tlscfg.HTTPSServerConfig(cfg.GatewayTLSCertFile, cfg.GatewayTLSKeyFile)
		if err != nil {
			log.Fatal("Failed to configure gateway HTTPS", zap.Error(err))
		}
		srv.TLSConfig = tlsCfg
	} else {
		log.Warn("GATEWAY_TLS_CERT_FILE is not set: serving plain HTTP, X-API-Key travels unencrypted (local development only)")
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	go func() {
		log.Info("Gateway HTTP server started",
			zap.Int("port", cfg.GatewayPort),
			zap.Int("metrics_port", cfg.MetricsPort),
			zap.String("publisher_grpc_target", targetAddr),
			zap.Int("grpc_client_pool_size", grpcClientPoolSize),
			zap.Duration("dns_refresh_interval", cfg.DNSRefreshInterval),
			zap.Duration("request_timeout", cfg.RequestTimeout),
			zap.Int("grpc_max_attempts", cfg.GRPCMaxAttempts),
			zap.Bool("mtls_enabled", cfg.MTLSEnabled),
			zap.Float64("rate_limit_rps", cfg.RateLimitRPS),
			zap.Int("rate_limit_burst", cfg.RateLimitBurst),
			zap.Bool("https_enabled", httpsEnabled),
		)
		var err error
		if httpsEnabled {
			err = srv.ListenAndServeTLS("", "")
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal("Gateway HTTP server error", zap.Error(err))
		}
	}()

	<-sigCtx.Done()
	log.Info("Shutdown signal received; draining active HTTP requests on gateway")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("Gateway HTTP server forced to shutdown", zap.Error(err))
	}

	for _, c := range conns {
		_ = c.Close()
	}

	// Metrics HTTP server is shut down LAST
	metricsCtx, metricsCancel := context.WithTimeout(context.Background(), 3*time.Second)
	metricsSrv.Shutdown(metricsCtx)
	metricsCancel()

	log.Info("Gateway service stopped")
	_ = log.Sync()
}
