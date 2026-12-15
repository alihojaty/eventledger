package server

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	_ "github.com/lib/pq"
)

// Low-severity audit finding: handlers returned raw database/broker/network error texts (hosts,
// ports, SQL) to the browser. They now return a generic message and log the details.
func TestDashboard_InternalErrorsDoNotLeakDetails(t *testing.T) {
	db, err := sql.Open("postgres", "postgres://user:secret@127.0.0.1:1/ledger?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	srv := NewDashboardServer(nil, db, "http://127.0.0.1:1", "secret-api-key")
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodPost, "http://localhost:8080/api/settlement/trigger", strings.NewReader(`{}`))
	req.Header.Set("X-API-Key", "secret-api-key")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	body := w.Body.String()
	if w.Code != http.StatusInternalServerError || !strings.Contains(body, "settlement failed") {
		t.Fatalf("expected a generic 500, got %d %s", w.Code, body)
	}
	for _, leak := range []string{"127.0.0.1", "dial", "connection refused", "secret"} {
		if strings.Contains(body, leak) {
			t.Fatalf("response leaks %q: %s", leak, body)
		}
	}

	req = httptest.NewRequest(http.MethodPost, "http://localhost:8080/api/gateway/send", strings.NewReader(`{"user_id":1,"currency":"USDT","amount":"1","idempotency_key":"evt-x"}`))
	req.Header.Set("X-API-Key", "secret-api-key")
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if body := w.Body.String(); strings.Contains(body, "127.0.0.1") || strings.Contains(body, "dial") {
		t.Fatalf("gateway proxy error leaks network details: %s", body)
	}
}
