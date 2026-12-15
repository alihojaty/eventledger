package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	DatabaseURL      string `env:"DATABASE_URL"`
	DatabaseURLFile  string `env:"DATABASE_URL_FILE"`
	DBHost           string `env:"DB_HOST" envDefault:"postgres"`
	DBPort           int    `env:"DB_PORT" envDefault:"5432"`
	DBUser           string `env:"DB_USER" envDefault:"postgres"`
	DBName           string `env:"DB_NAME" envDefault:"deposits_db"`
	DBSSLMode        string `env:"DB_SSLMODE" envDefault:"disable"`
	DBSSLRootCert    string `env:"DB_SSLROOTCERT"` // CA for sslmode=verify-full
	PostgresPassword string `env:"POSTGRES_PASSWORD"`
	PostgresPassFile string `env:"POSTGRES_PASSWORD_FILE"`
	MigrationsPath   string `env:"MIGRATIONS_PATH" envDefault:"file://migrations"`

	NatsURL          string `env:"NATS_URL" envDefault:"nats://localhost:4222"`
	NatsUser         string `env:"NATS_USER"`
	NatsPassword     string `env:"NATS_PASSWORD"`
	NatsPasswordFile string `env:"NATS_PASSWORD_FILE"`

	// AllowSimulatedDeposits enables the built-in random deposit generator and its NATS control
	// subject. It credits real balances, so it must never be enabled against a real ledger.
	AllowSimulatedDeposits bool `env:"ALLOW_SIMULATED_DEPOSITS" envDefault:"false"`

	WorkerCount        int           `env:"WORKER_COUNT" envDefault:"3"`
	RetryInterval      time.Duration `env:"RETRY_INTERVAL" envDefault:"5s"`
	SettlementInterval time.Duration `env:"SETTLEMENT_INTERVAL" envDefault:"5s"`
	// How often balances are recomputed from settled deposits (one run cluster-wide per interval).
	ReconciliationInterval time.Duration `env:"RECONCILIATION_INTERVAL" envDefault:"1m"`
	ShutdownTimeout        time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"10s"`
	MetricsPort            int           `env:"METRICS_PORT" envDefault:"9090"`

	PublishInterval     time.Duration `env:"PUBLISH_INTERVAL" envDefault:"1s"`
	PublishEnabled      bool          `env:"PUBLISH_ENABLED" envDefault:"false"`
	PublisherGRPCPort   int           `env:"PUBLISHER_GRPC_PORT" envDefault:"50051"`
	PublisherHealthPort int           `env:"PUBLISHER_HEALTH_PORT" envDefault:"8090"`
	DrainDelay          time.Duration `env:"DRAIN_DELAY" envDefault:"6s"`
	// How long an Idempotency-Key stays bound to its first payload in the durable store.
	IdempotencyKeyTTL time.Duration `env:"IDEMPOTENCY_KEY_TTL" envDefault:"24h"`
	ForceUnhealthy    bool          `env:"FORCE_UNHEALTHY" envDefault:"false"`

	GatewayPort        int           `env:"GATEWAY_PORT" envDefault:"8081"`
	PublisherGRPCAddr  string        `env:"PUBLISHER_GRPC_ADDR" envDefault:"localhost:50051"`
	DNSRefreshInterval time.Duration `env:"DNS_REFRESH_INTERVAL" envDefault:"2s"`
	APIKey             string        `env:"API_KEY"`
	APIKeyFile         string        `env:"API_KEY_FILE"`
	RequestTimeout     time.Duration `env:"REQUEST_TIMEOUT" envDefault:"3s"`
	RateLimitRPS       float64       `env:"RATE_LIMIT_RPS" envDefault:"500"`
	RateLimitBurst     int           `env:"RATE_LIMIT_BURST" envDefault:"200"`
	GRPCMaxAttempts    int           `env:"GRPC_MAX_ATTEMPTS" envDefault:"3"`
	GRPCRetryBackoff   time.Duration `env:"GRPC_RETRY_BACKOFF" envDefault:"50ms"`

	// Public HTTPS for the gateway. Both files must be set together; empty means plain HTTP.
	GatewayTLSCertFile string `env:"GATEWAY_TLS_CERT_FILE"`
	GatewayTLSKeyFile  string `env:"GATEWAY_TLS_KEY_FILE"`
	// Reverse proxies (IPs/CIDRs) allowed to set X-Forwarded-For. Empty trusts none.
	GatewayTrustedProxies []string `env:"GATEWAY_TRUSTED_PROXIES" envSeparator:","`
	// Failed authentications answered with 401 per client IP before switching to 429.
	AuthFailureRPS   float64 `env:"AUTH_FAILURE_RPS" envDefault:"10"`
	AuthFailureBurst int     `env:"AUTH_FAILURE_BURST" envDefault:"20"`

	MTLSEnabled bool   `env:"MTLS_ENABLED" envDefault:"false"`
	TLSCertFile string `env:"TLS_CERT_FILE"`
	TLSKeyFile  string `env:"TLS_KEY_FILE"`
	TLSCAFile   string `env:"TLS_CA_FILE"`

	LogLevel string `env:"LOG_LEVEL" envDefault:"info"`

	// Dashboard (it used to parse these with its own, diverging code).
	DashboardPort           int    `env:"PORT" envDefault:"8080"`
	DashboardAdminToken     string `env:"DASHBOARD_ADMIN_TOKEN"`
	DashboardAdminTokenFile string `env:"DASHBOARD_ADMIN_TOKEN_FILE"`
	GatewayURL              string `env:"GATEWAY_URL" envDefault:"http://localhost:8081"`
	GatewayCAFile           string `env:"GATEWAY_CA_FILE"`
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		return nil, fmt.Errorf("parsing environment variables: %w", err)
	}

	if err := cfg.resolveSecrets(); err != nil {
		return nil, err
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) resolveSecrets() error {
	if c.APIKeyFile != "" {
		val, err := ReadSecretFile(c.APIKeyFile)
		if err != nil {
			return fmt.Errorf("reading API_KEY_FILE: %w", err)
		}
		c.APIKey = val
	}

	if c.DatabaseURLFile != "" {
		val, err := ReadSecretFile(c.DatabaseURLFile)
		if err != nil {
			return fmt.Errorf("reading DATABASE_URL_FILE: %w", err)
		}
		c.DatabaseURL = val
	}

	if c.PostgresPassFile != "" {
		val, err := ReadSecretFile(c.PostgresPassFile)
		if err != nil {
			return fmt.Errorf("reading POSTGRES_PASSWORD_FILE: %w", err)
		}
		c.PostgresPassword = val
	}

	if c.NatsPasswordFile != "" {
		val, err := ReadSecretFile(c.NatsPasswordFile)
		if err != nil {
			return fmt.Errorf("reading NATS_PASSWORD_FILE: %w", err)
		}
		c.NatsPassword = val
	}
	c.NatsUser = strings.TrimSpace(c.NatsUser)
	c.NatsPassword = strings.TrimSpace(c.NatsPassword)

	if c.DashboardAdminTokenFile != "" {
		val, err := ReadSecretFile(c.DashboardAdminTokenFile)
		if err != nil {
			return fmt.Errorf("reading DASHBOARD_ADMIN_TOKEN_FILE: %w", err)
		}
		c.DashboardAdminToken = val
	}
	c.DashboardAdminToken = strings.TrimSpace(c.DashboardAdminToken)

	if c.DatabaseURL == "" && c.PostgresPassword != "" {
		query := url.Values{}
		query.Set("sslmode", c.DBSSLMode)
		if c.DBSSLRootCert != "" {
			query.Set("sslrootcert", c.DBSSLRootCert)
		}
		u := &url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(c.DBUser, c.PostgresPassword),
			Host:     fmt.Sprintf("%s:%d", c.DBHost, c.DBPort),
			Path:     c.DBName,
			RawQuery: query.Encode(),
		}
		c.DatabaseURL = u.String()
	} else if c.DatabaseURL != "" && c.PostgresPassword != "" {
		if parsed, err := url.Parse(c.DatabaseURL); err == nil {
			user := c.DBUser
			if parsed.User != nil && parsed.User.Username() != "" {
				user = parsed.User.Username()
			}
			parsed.User = url.UserPassword(user, c.PostgresPassword)
			c.DatabaseURL = parsed.String()
		}
	}

	return nil
}

func ReadSecretFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	val := strings.TrimSpace(string(b))
	if val == "" {
		return "", fmt.Errorf("secret file %s is empty", path)
	}
	return val, nil
}

func (c *Config) validate() error {
	if c.WorkerCount <= 0 {
		return fmt.Errorf("WORKER_COUNT must be greater than 0, got %d", c.WorkerCount)
	}
	if c.PublishInterval <= 0 {
		return fmt.Errorf("PUBLISH_INTERVAL must be greater than 0, got %v", c.PublishInterval)
	}
	if c.RetryInterval <= 0 {
		return fmt.Errorf("RETRY_INTERVAL must be greater than 0, got %v", c.RetryInterval)
	}
	// A non-positive interval used to be silently replaced by 5s; a typo must fail loudly instead.
	if c.SettlementInterval <= 0 {
		return fmt.Errorf("SETTLEMENT_INTERVAL must be greater than 0, got %v", c.SettlementInterval)
	}
	for name, port := range map[string]int{
		"METRICS_PORT":          c.MetricsPort,
		"DB_PORT":               c.DBPort,
		"PUBLISHER_GRPC_PORT":   c.PublisherGRPCPort,
		"PUBLISHER_HEALTH_PORT": c.PublisherHealthPort,
		"GATEWAY_PORT":          c.GatewayPort,
		"PORT":                  c.DashboardPort,
	} {
		if port < 1 || port > 65535 {
			return fmt.Errorf("%s must be a TCP port between 1 and 65535, got %d", name, port)
		}
	}
	if c.DNSRefreshInterval <= 0 {
		return fmt.Errorf("DNS_REFRESH_INTERVAL must be greater than 0, got %v", c.DNSRefreshInterval)
	}
	if c.RequestTimeout <= 0 {
		return fmt.Errorf("REQUEST_TIMEOUT must be greater than 0, got %v", c.RequestTimeout)
	}
	if c.GRPCMaxAttempts < 1 {
		return fmt.Errorf("GRPC_MAX_ATTEMPTS must be at least 1, got %d", c.GRPCMaxAttempts)
	}
	if c.GRPCRetryBackoff < 0 {
		return fmt.Errorf("GRPC_RETRY_BACKOFF cannot be negative, got %v", c.GRPCRetryBackoff)
	}
	if c.AuthFailureRPS < 0 || c.AuthFailureBurst < 0 {
		return fmt.Errorf("AUTH_FAILURE_RPS and AUTH_FAILURE_BURST cannot be negative (0 disables the limit)")
	}
	if u, err := url.Parse(c.GatewayURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("GATEWAY_URL must be an http(s) URL, got %q", c.GatewayURL)
	}
	if c.ReconciliationInterval < 10*time.Second {
		return fmt.Errorf("RECONCILIATION_INTERVAL must be at least 10s, got %v", c.ReconciliationInterval)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be greater than 0, got %v", c.ShutdownTimeout)
	}
	if c.DrainDelay < 0 {
		return fmt.Errorf("DRAIN_DELAY cannot be negative, got %v", c.DrainDelay)
	}
	if (c.NatsUser == "") != (c.NatsPassword == "") {
		return fmt.Errorf("NATS_USER and NATS_PASSWORD(_FILE) must be configured together")
	}
	if c.MTLSEnabled && (c.TLSCertFile == "" || c.TLSKeyFile == "" || c.TLSCAFile == "") {
		return fmt.Errorf("MTLS_ENABLED=true requires TLS_CERT_FILE, TLS_KEY_FILE and TLS_CA_FILE")
	}
	if (c.GatewayTLSCertFile == "") != (c.GatewayTLSKeyFile == "") {
		return fmt.Errorf("GATEWAY_TLS_CERT_FILE and GATEWAY_TLS_KEY_FILE must be configured together")
	}
	if c.IdempotencyKeyTTL < 10*time.Minute {
		return fmt.Errorf("IDEMPOTENCY_KEY_TTL must be at least the 10m stream deduplication window, got %v", c.IdempotencyKeyTTL)
	}
	if c.RateLimitRPS <= 0 || c.RateLimitBurst <= 0 {
		return fmt.Errorf("RATE_LIMIT_RPS and RATE_LIMIT_BURST must be greater than 0")
	}
	for _, p := range c.GatewayTrustedProxies {
		p = strings.TrimSpace(p)
		if net.ParseIP(p) == nil {
			if _, _, err := net.ParseCIDR(p); err != nil {
				return fmt.Errorf("GATEWAY_TRUSTED_PROXIES entry %q is not an IP or CIDR", p)
			}
		}
	}
	return nil
}
