// Package testenv guards integration tests that mutate external infrastructure.
//
// The integration tests TRUNCATE ledger tables, run migrations and purge/delete JetStream
// streams. They therefore never fall back to a default address: they only run when
// EVENTLEDGER_INTEGRATION=1 is set and the target is given explicitly, and the database name
// must end with "_test".
package testenv

import (
	"net/url"
	"os"
	"strings"
	"testing"
)

const (
	// EnableEnv must be "1" for integration tests to run.
	EnableEnv = "EVENTLEDGER_INTEGRATION"
	// DatabaseURLEnv names the dedicated, disposable test database.
	DatabaseURLEnv = "EVENTLEDGER_TEST_DATABASE_URL"
	// NATSURLEnv names the dedicated, disposable test NATS server.
	NATSURLEnv = "EVENTLEDGER_TEST_NATS_URL"
)

func requireEnabled(t testing.TB) {
	t.Helper()
	if os.Getenv(EnableEnv) != "1" {
		t.Skipf("integration test skipped: set %s=1 together with %s / %s pointing at disposable infrastructure",
			EnableEnv, DatabaseURLEnv, NATSURLEnv)
	}
}

// DatabaseURL returns the disposable test database URL, or skips the test when integration tests
// are not enabled. It fails the test if the database name does not end with "_test".
func DatabaseURL(t testing.TB) string {
	t.Helper()
	requireEnabled(t)

	raw := strings.TrimSpace(os.Getenv(DatabaseURLEnv))
	if raw == "" {
		t.Skipf("integration test skipped: %s is not set", DatabaseURLEnv)
	}
	if err := ValidateDatabaseURL(raw); err != nil {
		t.Fatalf("refusing to run destructive integration tests: %v", err)
	}
	return raw
}

// NATSURL returns the disposable test NATS URL, or skips the test when integration tests are not
// enabled or no URL is configured.
func NATSURL(t testing.TB) string {
	t.Helper()
	requireEnabled(t)

	raw := strings.TrimSpace(os.Getenv(NATSURLEnv))
	if raw == "" {
		t.Skipf("integration test skipped: %s is not set", NATSURLEnv)
	}
	return raw
}

// ValidateDatabaseURL reports an error unless the URL names a database ending in "_test".
func ValidateDatabaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return &invalidURLError{reason: "unparseable database URL"}
	}
	name := strings.TrimPrefix(u.Path, "/")
	if !strings.HasSuffix(name, "_test") {
		return &invalidURLError{reason: "database name " + `"` + name + `"` + ` must end with "_test"`}
	}
	return nil
}

type invalidURLError struct{ reason string }

func (e *invalidURLError) Error() string { return e.reason }
