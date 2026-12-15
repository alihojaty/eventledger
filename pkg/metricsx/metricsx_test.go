package metricsx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNewRegistry_IncludesBuildInfoAndStandardCollectors(t *testing.T) {
	t.Setenv("REVISION", "abc1234sha")
	t.Setenv("SERVICE_VERSION", "2.1.0")

	reg := NewRegistry("gateway", nil, "")

	c := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "gateway",
		Name:      "test_events_total",
		Help:      "Total test events.",
	})
	reg.MustRegister(c)
	c.Add(7)

	if got := ReadCounterValue(c); got != 7 {
		t.Fatalf("expected ReadCounterValue=7, got %d", got)
	}

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()
	Handler(reg).ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from /metrics, got %d", w.Code)
	}

	body := w.Body.String()
	if !strings.Contains(body, `gateway_build_info{`) || !strings.Contains(body, `revision="abc1234sha"`) {
		t.Errorf("expected gateway_build_info with revision label in /metrics output, got:\n%s", body)
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Errorf("expected standard Go collector metrics in /metrics output")
	}
}

func TestStartServer_CleanShutdown(t *testing.T) {
	reg := NewRegistry("publisher", nil, "")
	srv := StartServer(0, reg, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}

func TestStartServer_HealthCheckOption(t *testing.T) {
	var failing atomic.Bool
	srv := StartServer(0, prometheus.NewRegistry(), nil, WithHealthCheck(func() error {
		if failing.Load() {
			return errors.New("settlement loop stuck")
		}
		return nil
	}))
	defer srv.Shutdown(context.Background())

	handler := srv.httpSrv.Handler
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy check: expected 200, got %d", rec.Code)
	}
	failing.Store(true)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "settlement loop stuck") {
		t.Fatalf("failing check: expected 503 with the reason, got %d %q", rec.Code, rec.Body.String())
	}
}
