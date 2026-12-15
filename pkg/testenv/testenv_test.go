package testenv

import "testing"

func TestValidateDatabaseURL(t *testing.T) {
	cases := map[string]bool{
		"postgres://u:p@localhost:5432/deposits_test?sslmode=disable": true,
		"postgres://u:p@localhost:5432/deposits_db?sslmode=disable":   false,
		"postgres://u:p@localhost:5432/":                              false,
		"postgres://u:p@localhost:5432/test_deposits":                 false,
	}
	for raw, ok := range cases {
		if err := ValidateDatabaseURL(raw); (err == nil) != ok {
			t.Errorf("ValidateDatabaseURL(%q) error = %v, want ok=%v", raw, err, ok)
		}
	}
}

func TestIntegrationSkippedUnlessEnabled(t *testing.T) {
	t.Setenv(EnableEnv, "")
	t.Setenv(DatabaseURLEnv, "postgres://u:p@localhost:5432/deposits_db")

	skipped := t.Run("guarded", func(t *testing.T) {
		DatabaseURL(t)
		t.Fatal("DatabaseURL must skip when integration tests are not enabled")
	})
	if !skipped {
		t.Fatal("expected the guarded subtest to be skipped, not failed")
	}
}
