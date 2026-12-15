package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testAdminToken = "test-admin-token-0123456789abcdef"

func newAuthTestServer(t *testing.T, adminToken string) (*DashboardServer, *http.ServeMux) {
	t.Helper()
	t.Setenv("ALLOW_SIMULATED_DEPOSITS", "")
	t.Setenv("PUBLISH_ENABLED", "")
	srv := NewDashboardServer(nil, nil, "http://localhost:8081", "secret-api-key")
	srv.SetAdminToken(adminToken)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	return srv, mux
}

func postJSON(mux *http.ServeMux, path, body string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "http://localhost:8080"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for _, c := range cookies {
		req.AddCookie(c)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	return w
}

func sessionCookieFrom(t *testing.T, w *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	for _, c := range w.Result().Cookies() {
		if c.Name == dashboardSessionCook {
			return c
		}
	}
	t.Fatalf("expected a %s cookie in response, got none", dashboardSessionCook)
	return nil
}

// Regression test for audit finding C1: loading the page must never grant a session.
func TestDashboard_UIDoesNotGrantSession(t *testing.T) {
	_, mux := newAuthTestServer(t, testAdminToken)

	req := httptest.NewRequest(http.MethodGet, "http://localhost:8080/", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for GET /, got %d", w.Code)
	}
	if cookies := w.Result().Cookies(); len(cookies) != 0 {
		t.Fatalf("GET / must not set any cookie, got %v", cookies)
	}
	if got := w.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("expected X-Frame-Options DENY, got %q", got)
	}

	forged := &http.Cookie{Name: dashboardSessionCook, Value: strings.Repeat("a", 64)}
	for _, ep := range []string{"/api/gateway/send", "/api/dlq/replay", "/api/settlement/trigger", "/api/publisher/toggle"} {
		if w := postJSON(mux, ep, `{}`, forged); w.Code != http.StatusUnauthorized {
			t.Fatalf("%s with forged session cookie: expected 401, got %d", ep, w.Code)
		}
	}
}

func TestDashboard_LoginLogoutFlow(t *testing.T) {
	srv, mux := newAuthTestServer(t, testAdminToken)
	srv.SetSimulationAllowed(true)

	if w := postJSON(mux, "/api/login", `{"token":"wrong-token-wrong-token"}`); w.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: expected 401, got %d", w.Code)
	} else if len(w.Result().Cookies()) != 0 {
		t.Fatalf("wrong token must not set a cookie")
	}

	w := postJSON(mux, "/api/login", `{"token":"`+testAdminToken+`"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("valid token: expected 200, got %d (%s)", w.Code, w.Body.String())
	}
	cookie := sessionCookieFrom(t, w)
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.MaxAge <= 0 {
		t.Fatalf("session cookie must be HttpOnly, SameSite=Strict and expiring, got %+v", cookie)
	}

	if w := postJSON(mux, "/api/publisher/toggle", `{}`, cookie); w.Code != http.StatusOK {
		t.Fatalf("authenticated toggle: expected 200, got %d", w.Code)
	}

	if w := postJSON(mux, "/api/logout", `{}`, cookie); w.Code != http.StatusOK {
		t.Fatalf("logout: expected 200, got %d", w.Code)
	}
	if w := postJSON(mux, "/api/publisher/toggle", `{}`, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("revoked session: expected 401, got %d", w.Code)
	}
}

func TestDashboard_LoginDisabledWithoutAdminToken(t *testing.T) {
	_, mux := newAuthTestServer(t, "")
	if w := postJSON(mux, "/api/login", `{"token":""}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("login without configured admin token: expected 503, got %d", w.Code)
	}
}

func TestDashboard_LoginRejectsCrossOrigin(t *testing.T) {
	_, mux := newAuthTestServer(t, testAdminToken)
	req := httptest.NewRequest(http.MethodPost, "http://localhost:8080/api/login", strings.NewReader(`{"token":"`+testAdminToken+`"}`))
	req.Header.Set("Origin", "http://evil.example.com")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("cross-origin login: expected 403, got %d", w.Code)
	}
	if len(w.Result().Cookies()) != 0 {
		t.Fatalf("cross-origin login must not set a cookie")
	}
}

func TestDashboard_SessionExpires(t *testing.T) {
	srv, mux := newAuthTestServer(t, testAdminToken)
	srv.SetSimulationAllowed(true)
	srv.SetSessionTTL(30 * time.Millisecond)

	cookie := sessionCookieFrom(t, postJSON(mux, "/api/login", `{"token":"`+testAdminToken+`"}`))
	time.Sleep(60 * time.Millisecond)
	if w := postJSON(mux, "/api/publisher/toggle", `{}`, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("expired session: expected 401, got %d", w.Code)
	}
}

func TestDashboard_ChangingAdminTokenRevokesSessions(t *testing.T) {
	srv, mux := newAuthTestServer(t, testAdminToken)
	srv.SetSimulationAllowed(true)

	cookie := sessionCookieFrom(t, postJSON(mux, "/api/login", `{"token":"`+testAdminToken+`"}`))
	srv.SetAdminToken("another-admin-token-fedcba9876543210")
	if w := postJSON(mux, "/api/publisher/toggle", `{}`, cookie); w.Code != http.StatusUnauthorized {
		t.Fatalf("session issued under the old token: expected 401, got %d", w.Code)
	}
}

func TestDashboard_SessionStoreIsBounded(t *testing.T) {
	srv, _ := newAuthTestServer(t, testAdminToken)
	now := time.Now()
	for i := 0; i < maxActiveSessions+50; i++ {
		if _, _, err := srv.issueSession(now); err != nil {
			t.Fatalf("issueSession: %v", err)
		}
	}
	srv.authMu.Lock()
	n := len(srv.sessions)
	srv.authMu.Unlock()
	if n > maxActiveSessions {
		t.Fatalf("expected at most %d sessions, got %d", maxActiveSessions, n)
	}
}

// The simulated deposit generator must not be controllable unless explicitly allowed (C3).
func TestDashboard_ToggleForbiddenWhenSimulationDisabled(t *testing.T) {
	_, mux := newAuthTestServer(t, testAdminToken)
	req := httptest.NewRequest(http.MethodPost, "http://localhost:8080/api/publisher/toggle", strings.NewReader(`{}`))
	req.Header.Set("X-API-Key", "secret-api-key")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("toggle with simulation disabled: expected 403, got %d", w.Code)
	}
}

func TestDashboard_ReplayRequiresDLQSequence(t *testing.T) {
	_, mux := newAuthTestServer(t, testAdminToken)
	body := `{"dlq_sequence":0,"new_payload":"{\"event_id\":\"evt-1\",\"user_id\":7,\"currency\":\"USDT\",\"amount\":\"10\"}"}`
	req := httptest.NewRequest(http.MethodPost, "http://localhost:8080/api/dlq/replay", strings.NewReader(body))
	req.Header.Set("X-API-Key", "secret-api-key")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("replay without dlq_sequence: expected 400, got %d", w.Code)
	}
}

// Audit finding: /api/stats exposes balances, recent deposits and DLQ payloads, so it requires the
// same authentication as the mutating endpoints; snapshots are shared between pollers.
func TestDashboard_StatsRequiresAuthenticationAndIsCached(t *testing.T) {
	srv, mux := newAuthTestServer(t, testAdminToken)
	srv.prometheusURL = "http://127.0.0.1:1"
	srv.publisherHost = "127.0.0.1"
	srv.publisherPort = "1"

	get := func(header, cookie string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "http://localhost:8080/api/stats", nil)
		if header != "" {
			req.Header.Set("X-API-Key", header)
		}
		if cookie != "" {
			req.AddCookie(&http.Cookie{Name: dashboardSessionCook, Value: cookie})
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w
	}

	if w := get("", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous /api/stats: expected 401, got %d", w.Code)
	}
	if w := get("wrong-key", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("wrong key: expected 401, got %d", w.Code)
	}

	cookie := sessionCookieFrom(t, postJSON(mux, "/api/login", `{"token":"`+testAdminToken+`"}`))
	first := get("", cookie.Value)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), `"reconciliation"`) {
		t.Fatalf("authenticated /api/stats: expected 200 with a snapshot, got %d %s", first.Code, first.Body.String())
	}
	second := get("secret-api-key", "")
	if second.Code != http.StatusOK || second.Body.String() != first.Body.String() {
		t.Fatalf("a poll within the cache TTL must reuse the snapshot")
	}
}
