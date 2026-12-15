package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/config"
	"github.com/alihojaty/reliable-deposit-processor/pkg/logger"
	"github.com/alihojaty/reliable-deposit-processor/pkg/metricsx"
	"github.com/alihojaty/reliable-deposit-processor/services/dashboard/internal/metrics"
	"github.com/alihojaty/reliable-deposit-processor/services/dashboard/internal/server"
	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Same configuration loader as every other service (secret files, DB URL construction, NATS
	// credentials and validation); the dashboard used to parse these with its own diverging code.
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
		hostname = "dashboard-local"
	}
	log := baseLog.With(
		zap.String("service", "dashboard"),
		zap.String("instance_id", hostname),
	)

	if cfg.APIKey == "" {
		log.Fatal("API_KEY or API_KEY_FILE is required (the dashboard proxies to the gateway with it)")
	}
	if cfg.DashboardAdminToken == "" {
		log.Warn("DASHBOARD_ADMIN_TOKEN is not configured; interactive dashboard login is disabled and every endpoint except /healthz needs an X-API-Key header")
	} else if len(cfg.DashboardAdminToken) < server.MinAdminTokenLength {
		log.Fatal("Dashboard admin token is too short", zap.Int("min_length", server.MinAdminTokenLength))
	}

	var natsOpts []nats.Option
	if cfg.NatsUser != "" {
		natsOpts = append(natsOpts, nats.UserInfo(cfg.NatsUser, cfg.NatsPassword))
	}

	nc := connectNATSWithRetry(ctx, cfg.NatsURL, log, natsOpts...)
	if nc == nil {
		return
	}

	var db *sql.DB
	if cfg.DatabaseURL != "" {
		db, err = sql.Open("postgres", cfg.DatabaseURL)
		if err != nil {
			log.Warn("DB open failed", zap.Error(err))
		} else {
			db.SetMaxOpenConns(15)
			db.SetMaxIdleConns(5)
			db.SetConnMaxLifetime(5 * time.Minute)
			db.SetConnMaxIdleTime(2 * time.Minute)
		}
	} else {
		log.Warn("No database configured; ledger panels and reconciliation status stay empty")
	}

	promReg := metricsx.NewRegistry("dashboard", db, cfg.DBName)
	dashMetrics := metrics.NewDashboardMetrics(promReg)
	metricsSrv := metricsx.StartServer(cfg.MetricsPort, promReg, log)

	srv := server.NewDashboardServer(nc, db, cfg.GatewayURL, cfg.APIKey)
	srv.SetMetrics(dashMetrics)
	srv.SetLogger(log)
	srv.SetAdminToken(cfg.DashboardAdminToken)
	srv.SetSimulationAllowed(cfg.AllowSimulatedDeposits)
	if cfg.GatewayCAFile != "" {
		if err := srv.SetGatewayCA(cfg.GatewayCAFile); err != nil {
			log.Fatal("Failed to load GATEWAY_CA_FILE", zap.Error(err))
		}
	} else if strings.HasPrefix(cfg.GatewayURL, "https://") {
		log.Warn("GATEWAY_URL is https but GATEWAY_CA_FILE is not set; the gateway certificate must chain to a system CA")
	}
	if err := srv.StartNATSListener(ctx); err != nil {
		log.Warn("Initial NATS listener registration delayed", zap.Error(err))
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.DashboardPort),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	go func() {
		log.Info("Enterprise Cluster Dashboard listening",
			zap.Int("port", cfg.DashboardPort),
			zap.Int("metrics_port", cfg.MetricsPort),
		)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("HTTP server error", zap.Error(err))
		}
	}()

	<-ctx.Done()
	log.Info("Shutdown signal received; stopping dashboard HTTP server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = httpServer.Shutdown(shutdownCtx)
	cancel()

	nc.Close()
	if db != nil {
		_ = db.Close()
	}

	// Shut down Prometheus metrics HTTP server LAST
	metricsCtx, metricsCancel := context.WithTimeout(context.Background(), 3*time.Second)
	metricsSrv.Shutdown(metricsCtx)
	metricsCancel()

	log.Info("Dashboard service stopped")
	_ = log.Sync()
}

func connectNATSWithRetry(ctx context.Context, natsURL string, log *zap.Logger, extraOpts ...nats.Option) *nats.Conn {
	backoff := 500 * time.Millisecond
	opts := append([]nats.Option{
		nats.Name("reliable-deposit-dashboard"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(1 * time.Second),
	}, extraOpts...)
	for {
		nc, err := nats.Connect(natsURL, opts...)
		if err == nil {
			return nc
		}
		log.Warn("Waiting for NATS", zap.String("nats_url", redactURL(natsURL)), zap.Error(err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
}

func redactURL(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		return u.Redacted()
	}
	return "<unparseable url>"
}
