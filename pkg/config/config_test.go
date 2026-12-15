package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoad_OSEnvOverridesDotEnv(t *testing.T) {
	tmpDir := t.TempDir()
	envFile := filepath.Join(tmpDir, ".env")

	envContent := "WORKER_COUNT=5\n"

	if err := os.WriteFile(envFile, []byte(envContent), 0600); err != nil {
		t.Fatalf("failed to write temp .env file: %v", err)
	}

	origDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working dir: %v", err)
	}
	defer func() { _ = os.Chdir(origDir) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("failed to chdir: %v", err)
	}

	t.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/testdb")
	t.Setenv("NATS_URL", "nats://localhost:4222")
	t.Setenv("WORKER_COUNT", "12")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error loading config: %v", err)
	}

	if cfg.WorkerCount != 12 {
		t.Errorf("expected OS env WORKER_COUNT=12 to override .env (5), but got %d", cfg.WorkerCount)
	}
}

func TestLoad_Defaults_NoDefaultSecrets(t *testing.T) {
	os.Clearenv()

	cfg, err := Load()
	if err != nil {
		t.Fatalf("failed to load default config: %v", err)
	}

	if cfg.GatewayPort != 8081 {
		t.Errorf("expected GatewayPort 8081, got %d", cfg.GatewayPort)
	}
	if cfg.PublisherGRPCPort != 50051 {
		t.Errorf("expected PublisherGRPCPort 50051, got %d", cfg.PublisherGRPCPort)
	}
	if cfg.APIKey != "" {
		t.Errorf("expected empty default APIKey, got %q", cfg.APIKey)
	}
	if cfg.DatabaseURL != "" {
		t.Errorf("expected empty default DatabaseURL when no password is provided, got %q", cfg.DatabaseURL)
	}
	if cfg.RequestTimeout != 3*time.Second {
		t.Errorf("expected RequestTimeout 3s, got %v", cfg.RequestTimeout)
	}
}

func TestLoad_SecretFiles(t *testing.T) {
	os.Clearenv()
	tmpDir := t.TempDir()

	apiKeyFile := filepath.Join(tmpDir, "api_key")
	dbPassFile := filepath.Join(tmpDir, "postgres_password")

	if err := os.WriteFile(apiKeyFile, []byte("swarm-secret-api-key\n"), 0600); err != nil {
		t.Fatalf("failed to write api_key secret file: %v", err)
	}
	if err := os.WriteFile(dbPassFile, []byte("swarm-db-pass-999\n"), 0600); err != nil {
		t.Fatalf("failed to write postgres_password secret file: %v", err)
	}

	t.Setenv("API_KEY_FILE", apiKeyFile)
	t.Setenv("POSTGRES_PASSWORD_FILE", dbPassFile)
	t.Setenv("DB_HOST", "postgres")
	t.Setenv("DB_PORT", "5432")
	t.Setenv("DB_USER", "postgres")
	t.Setenv("DB_NAME", "deposits_db")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("failed to load config with secret files: %v", err)
	}

	if cfg.APIKey != "swarm-secret-api-key" {
		t.Errorf("expected APIKey 'swarm-secret-api-key', got %q", cfg.APIKey)
	}
	expectedDSN := "postgres://postgres:swarm-db-pass-999@postgres:5432/deposits_db?sslmode=disable"
	if !strings.EqualFold(cfg.DatabaseURL, expectedDSN) {
		t.Errorf("expected DatabaseURL %q, got %q", expectedDSN, cfg.DatabaseURL)
	}
}

func TestLoad_NATSCredentialsFromSecretFile(t *testing.T) {
	os.Clearenv()
	passFile := filepath.Join(t.TempDir(), "nats_password")
	if err := os.WriteFile(passFile, []byte("nats-secret-pass\n"), 0600); err != nil {
		t.Fatalf("failed to write nats_password secret file: %v", err)
	}
	t.Setenv("NATS_USER", "depositor")
	t.Setenv("NATS_PASSWORD_FILE", passFile)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("failed to load config with NATS secret file: %v", err)
	}
	if cfg.NatsUser != "depositor" || cfg.NatsPassword != "nats-secret-pass" {
		t.Errorf("expected NATS credentials depositor/nats-secret-pass, got %q/%q", cfg.NatsUser, cfg.NatsPassword)
	}
	if cfg.AllowSimulatedDeposits {
		t.Errorf("ALLOW_SIMULATED_DEPOSITS must default to false")
	}
}

func TestLoad_NATSCredentialsMustBePaired(t *testing.T) {
	os.Clearenv()
	t.Setenv("NATS_USER", "publisher")
	if _, err := Load(); err == nil {
		t.Fatalf("expected an error when NATS_USER is set without a password")
	}

	os.Clearenv()
	t.Setenv("NATS_PASSWORD", "orphan-password")
	if _, err := Load(); err == nil {
		t.Fatalf("expected an error when NATS_PASSWORD is set without a user")
	}
}

func TestLoad_DatabaseURLWithVerifyFullTLS(t *testing.T) {
	os.Clearenv()
	t.Setenv("DB_USER", "deposit_app")
	t.Setenv("POSTGRES_PASSWORD", "app-pass")
	t.Setenv("DB_SSLMODE", "verify-full")
	t.Setenv("DB_SSLROOTCERT", "/run/secrets/tls_ca_crt")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := "postgres://deposit_app:app-pass@postgres:5432/deposits_db?sslmode=verify-full&sslrootcert=%2Frun%2Fsecrets%2Ftls_ca_crt"
	if cfg.DatabaseURL != want {
		t.Errorf("DatabaseURL = %q, want %q", cfg.DatabaseURL, want)
	}
}

func TestLoad_RejectsInvalidValuesInsteadOfCorrectingThem(t *testing.T) {
	cases := map[string]string{
		"SETTLEMENT_INTERVAL": "0s",
		"METRICS_PORT":        "70000",
		"PORT":                "0",
		"GRPC_MAX_ATTEMPTS":   "0",
		"REQUEST_TIMEOUT":     "-1s",
		"AUTH_FAILURE_RPS":    "-5",
		"GATEWAY_URL":         "gateway:8081",
	}
	for key, value := range cases {
		os.Clearenv()
		t.Setenv(key, value)
		if _, err := Load(); err == nil {
			t.Errorf("%s=%s: expected a validation error", key, value)
		}
	}
}

func TestLoad_DashboardSettings(t *testing.T) {
	os.Clearenv()
	tokenFile := filepath.Join(t.TempDir(), "dashboard_admin_token")
	if err := os.WriteFile(tokenFile, []byte("dashboard-admin-token-0123456789\n"), 0600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	t.Setenv("DASHBOARD_ADMIN_TOKEN_FILE", tokenFile)
	t.Setenv("GATEWAY_URL", "https://gateway:8081")
	t.Setenv("PORT", "18080")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DashboardAdminToken != "dashboard-admin-token-0123456789" || cfg.DashboardPort != 18080 || cfg.GatewayURL != "https://gateway:8081" {
		t.Fatalf("unexpected dashboard settings: token=%q port=%d url=%q", cfg.DashboardAdminToken, cfg.DashboardPort, cfg.GatewayURL)
	}
}
