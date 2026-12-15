package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/alihojaty/reliable-deposit-processor/pkg/tlscfg"
	"github.com/alihojaty/reliable-deposit-processor/services/dashboard/internal/metrics"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	streamDeposits       = "DEPOSITS"
	subjectDepositEvents = "deposits.events"
	streamDepositsDLQ    = "DEPOSITS_DLQ"
	maxDashboardBodySize = 32 * 1024 // 32 KB
	dashboardSessionCook = "dashboard_session"
	defaultSessionTTL    = 8 * time.Hour
	maxActiveSessions    = 256
	maxLoginBodySize     = 4 * 1024 // 4 KB
	// MinAdminTokenLength is the minimum accepted length of DASHBOARD_ADMIN_TOKEN.
	MinAdminTokenLength = 16
	gatewaySnapGraceTTL = 6 * time.Second
	promCacheTTL        = 1500 * time.Millisecond
	// statsCacheTTL bounds how often /api/stats fans out to its backends, however many pollers.
	statsCacheTTL  = time.Second
	routeUnmatched = "unmatched"
)

type DepositorTelemetry struct {
	InstanceID      string    `json:"instance_id"`
	WorkerCount     int       `json:"worker_count"`
	ProcessedTotal  uint64    `json:"processed_total"`
	FailedTotal     uint64    `json:"failed_total"`
	DuplicatesTotal uint64    `json:"duplicates_total"`
	CurrentTPS      float64   `json:"current_tps"`
	Timestamp       time.Time `json:"timestamp"`
	LastSeen        time.Time `json:"-"`
}

type PublisherTelemetry struct {
	InstanceID        string  `json:"instance_id"`
	Status            string  `json:"status"`
	Live              bool    `json:"live"`
	Ready             bool    `json:"ready"`
	Draining          bool    `json:"draining"`
	NATSConnected     bool    `json:"nats_connected"`
	ProcessedRequests uint64  `json:"processed_requests"`
	InFlightRequests  int64   `json:"in_flight_requests"`
	UptimeSeconds     float64 `json:"uptime_seconds"`
}

// Reconciliation status values reported to the UI.
const (
	ReconciliationOK          = "ok"
	ReconciliationDiscrepancy = "discrepancy"
	ReconciliationStale       = "stale"   // latest run is older than maxReconciliationAge
	ReconciliationPending     = "pending" // no reconciliation run exists yet
	maxReconciliationAge      = 10 * time.Minute
)

type LedgerReconciliationReport struct {
	IsBalanced        bool                    `json:"is_balanced"`
	Status            string                  `json:"status"`
	SummaryDriftCount int                     `json:"summary_drift_count"`
	DiscrepancyCount  int                     `json:"discrepancy_count"`
	SettledCount      int64                   `json:"settled_count"`
	PendingCount      int64                   `json:"pending_count"`
	TotalLedgerUSDT   string                  `json:"total_ledger_usdt"`
	TotalLedgerBTC    string                  `json:"total_ledger_btc"`
	TotalLedgerIRT    string                  `json:"total_ledger_irt"`
	CheckedAt         string                  `json:"checked_at"`
	Discrepancies     []LedgerDiscrepancyItem `json:"discrepancies"`
}

type LedgerDiscrepancyItem struct {
	UserID          int    `json:"user_id"`
	Currency        string `json:"currency"`
	ExpectedBalance string `json:"expected_balance"`
	ActualBalance   string `json:"actual_balance"`
	Difference      string `json:"difference"`
}

type DLQInspectorItem struct {
	DLQSequence    uint64 `json:"dlq_sequence"`
	EventID        string `json:"event_id"`
	ErrorCode      string `json:"error_code"`
	SourceStream   string `json:"source_stream"`
	Subject        string `json:"subject"`
	StreamSequence uint64 `json:"stream_sequence"`
	OriginalEvent  string `json:"original_event"`
	Reason         string `json:"reason"`
	Timestamp      string `json:"timestamp"`
}

type GatewayTelemetry struct {
	Online           bool    `json:"online"`
	Ready            bool    `json:"ready"`
	MTLSEnabled      bool    `json:"mtls_enabled"`
	RateLimitRPS     float64 `json:"rate_limit_rps"`
	RateLimitBurst   int     `json:"rate_limit_burst"`
	TotalRequests    uint64  `json:"total_requests"`
	Accepted202      uint64  `json:"accepted_202"`
	Duplicates       uint64  `json:"duplicates"`
	BadRequest400    uint64  `json:"bad_request_400"`
	Unauthorized401  uint64  `json:"unauthorized_401"`
	PayloadLarge413  uint64  `json:"payload_large_413"`
	RateLimited429   uint64  `json:"rate_limited_429"`
	UpstreamError5xx uint64  `json:"upstream_error_5xx"`
	GRPCRetries      uint64  `json:"grpc_retries"`
}

type PrometheusTelemetry struct {
	Online               bool    `json:"online"`
	TargetsUp            int     `json:"targets_up"`
	TargetsTotal         int     `json:"targets_total"`
	TSDBHeadSeries       int64   `json:"tsdb_head_series"`
	GatewayReqRate1m     float64 `json:"gateway_req_rate_1m"`
	GatewayErrorRatio1m  float64 `json:"gateway_error_ratio_1m"`
	GatewayP50Ms         float64 `json:"gateway_p50_ms"`
	GatewayP95Ms         float64 `json:"gateway_p95_ms"`
	GatewayP99Ms         float64 `json:"gateway_p99_ms"`
	PubAckP99Ms          float64 `json:"pub_ack_p99_ms"`
	EventAgeP50Ms        float64 `json:"event_age_p50_ms"`
	EventAgeP95Ms        float64 `json:"event_age_p95_ms"`
	EventAgeP99Ms        float64 `json:"event_age_p99_ms"`
	BatchIngestP99Ms     float64 `json:"batch_ingest_p99_ms"`
	DepositorConsumerLag int64   `json:"depositor_consumer_lag"`
	LastSettlementAgeSec float64 `json:"last_settlement_age_sec"`
}

type cachedGatewaySnap struct {
	snap     GatewayTelemetry
	lastSeen time.Time
}

type AggregatedResponse struct {
	PublisherReplicas int                        `json:"publisher_replicas"`
	ActiveReplicas    int                        `json:"active_replicas"`
	TotalWorkers      int                        `json:"total_workers"`
	GlobalTPS         float64                    `json:"global_tps"`
	GlobalProcessed   uint64                     `json:"global_processed"`
	GlobalFailed      uint64                     `json:"global_failed"`
	GlobalDuplicate   uint64                     `json:"global_duplicates"`
	DBTotalDeposits   int64                      `json:"db_total_deposits"`
	DBSettledDeposits int64                      `json:"db_settled_deposits"`
	DBPendingDeposits int64                      `json:"db_pending_deposits"`
	DLQTotalCount     uint64                     `json:"dlq_total_count"`
	PublishEnabled    bool                       `json:"publish_enabled"`
	SimulationAllowed bool                       `json:"simulation_allowed"`
	Gateway           GatewayTelemetry           `json:"gateway"`
	Prometheus        PrometheusTelemetry        `json:"prometheus"`
	Reconciliation    LedgerReconciliationReport `json:"reconciliation"`
	Publishers        []PublisherTelemetry       `json:"publishers"`
	Replicas          []DepositorTelemetry       `json:"replicas"`
	RecentDeposits    []RecentDepositItem        `json:"recent_deposits"`
	DLQMessages       []DLQInspectorItem         `json:"dlq_messages"`
	Balances          []UserBalanceRow           `json:"balances"`
}

type RecentDepositItem struct {
	OrderNum    int64  `json:"order_num"`
	EventID     string `json:"event_id"`
	UserID      int    `json:"user_id"`
	Currency    string `json:"currency"`
	Amount      string `json:"amount"`
	IsSettled   bool   `json:"is_settled"`
	ProcessedAt string `json:"processed_at"`
}

type UserBalanceRow struct {
	UserID    int    `json:"user_id"`
	USDT      string `json:"usdt"`
	BTC       string `json:"btc"`
	IRT       string `json:"irt"`
	UpdatedAt string `json:"updated_at"`
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

type DashboardServer struct {
	mu             sync.RWMutex
	replicas       map[string]DepositorTelemetry
	nc             *nats.Conn
	js             jetstream.JetStream
	db             *sql.DB
	gatewayURL     string
	gatewayScheme  string
	gatewayTLS     *tls.Config
	gatewayHost    string
	gatewayPort    string
	publisherHost  string
	publisherPort  string
	prometheusURL  string
	apiKey         string
	apiKeyHash     [32]byte
	httpClient     *http.Client
	metrics        *metrics.DashboardMetrics
	logger         *zap.Logger
	publishEnabled atomic.Bool
	loadgenRunning atomic.Bool

	// simulationAllowed gates the simulated deposit generator toggle. It must stay false for any
	// deployment whose ledger holds real balances (ALLOW_SIMULATED_DEPOSITS).
	simulationAllowed atomic.Bool
	cookieSecure      bool

	// Interactive admin sessions. A session is only issued by POST /api/login after the caller
	// proves knowledge of DASHBOARD_ADMIN_TOKEN; only SHA-256 hashes of session IDs are kept.
	authMu         sync.Mutex
	adminTokenSet  bool
	adminTokenHash [32]byte
	sessions       map[[32]byte]time.Time
	sessionTTL     time.Duration

	gwCacheMu sync.Mutex
	gwSnaps   map[string]cachedGatewaySnap

	promCacheMu sync.Mutex
	cachedProm  PrometheusTelemetry
	lastPromAt  time.Time

	statsMu      sync.Mutex
	statsBody    []byte
	statsBuiltAt time.Time

	reconMu       sync.Mutex
	cachedRecon   LedgerReconciliationReport
	cachedDBCount int64
	lastReconAt   time.Time
	lastReconProc uint64
}

func NewDashboardServer(nc *nats.Conn, db *sql.DB, extra ...string) *DashboardServer {
	var js jetstream.JetStream
	if nc != nil {
		js, _ = jetstream.New(nc)
	}
	gwURL := "http://localhost:8081"
	key := ""
	if len(extra) > 0 && extra[0] != "" {
		gwURL = extra[0]
	} else if env := os.Getenv("GATEWAY_URL"); env != "" {
		gwURL = env
	}
	if len(extra) > 1 && extra[1] != "" {
		key = extra[1]
	} else if env := os.Getenv("API_KEY"); env != "" {
		key = env
	}

	gwHost := "gateway"
	gwPort := "8081"
	gwScheme := "http"
	if parsedGW, err := url.Parse(gwURL); err == nil && parsedGW.Host != "" {
		if parsedGW.Scheme == "https" {
			gwScheme = "https"
		}
		if h, p, splitErr := net.SplitHostPort(parsedGW.Host); splitErr == nil {
			gwHost = h
			gwPort = p
		} else {
			gwHost = parsedGW.Host
		}
	}

	pubHost := os.Getenv("PUBLISHER_HOST")
	if pubHost == "" {
		pubHost = "publisher"
	}
	pubPort := os.Getenv("PUBLISHER_HEALTH_PORT")
	if pubPort == "" {
		pubPort = "8090"
	}

	promURL := os.Getenv("PROMETHEUS_URL")
	if promURL == "" {
		promURL = "http://prometheus:9090"
	}

	s := &DashboardServer{
		replicas:      make(map[string]DepositorTelemetry),
		nc:            nc,
		js:            js,
		db:            db,
		gatewayURL:    strings.TrimRight(gwURL, "/"),
		gatewayScheme: gwScheme,
		gatewayHost:   gwHost,
		gatewayPort:   gwPort,
		publisherHost: pubHost,
		publisherPort: pubPort,
		prometheusURL: strings.TrimRight(promURL, "/"),
		apiKey:        key,
		apiKeyHash:    sha256.Sum256([]byte(key)),
		cookieSecure:  strings.EqualFold(os.Getenv("DASHBOARD_COOKIE_SECURE"), "true"),
		sessions:      make(map[[32]byte]time.Time),
		sessionTTL:    defaultSessionTTL,
		httpClient:    &http.Client{Timeout: 3 * time.Second},
		metrics:       metrics.NewDashboardMetrics(prometheus.NewRegistry()),
		logger:        zap.NewNop(),
		gwSnaps:       make(map[string]cachedGatewaySnap),
		cachedRecon: LedgerReconciliationReport{
			IsBalanced:      true,
			TotalLedgerUSDT: "0",
			TotalLedgerBTC:  "0",
			TotalLedgerIRT:  "0",
			CheckedAt:       time.Now().Format("15:04:05"),
			Discrepancies:   []LedgerDiscrepancyItem{},
		},
	}
	s.simulationAllowed.Store(strings.EqualFold(os.Getenv("ALLOW_SIMULATED_DEPOSITS"), "true"))
	initialPub := s.simulationAllowed.Load() && strings.EqualFold(os.Getenv("PUBLISH_ENABLED"), "true")
	s.publishEnabled.Store(initialPub)
	return s
}

// SetAdminToken configures the secret required by POST /api/login. An empty token disables
// interactive login entirely (fail closed). Changing the token invalidates all existing sessions.
func (s *DashboardServer) SetAdminToken(token string) {
	token = strings.TrimSpace(token)
	s.authMu.Lock()
	defer s.authMu.Unlock()
	s.adminTokenSet = token != ""
	s.adminTokenHash = sha256.Sum256([]byte(token))
	clear(s.sessions)
}

// SetGatewayCA makes every request to the gateway trust only the CA in caFile. The certificate is
// verified against the gateway host name even when replicas are addressed by IP.
func (s *DashboardServer) SetGatewayCA(caFile string) error {
	cfg, err := tlscfg.ClientTrustConfig(caFile)
	if err != nil {
		return err
	}
	cfg.ServerName = s.gatewayHost
	s.gatewayTLS = cfg

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = cfg
	s.httpClient = &http.Client{Timeout: 3 * time.Second, Transport: transport}
	return nil
}

// SetSimulationAllowed enables or disables the simulated deposit generator controls.
func (s *DashboardServer) SetSimulationAllowed(allowed bool) {
	s.simulationAllowed.Store(allowed)
	if !allowed {
		s.publishEnabled.Store(false)
	}
}

// SetSessionTTL overrides the lifetime of newly issued admin sessions.
func (s *DashboardServer) SetSessionTTL(ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	s.authMu.Lock()
	s.sessionTTL = ttl
	s.authMu.Unlock()
}

func newSessionID() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// issueSession stores a new session and returns its ID and expiry. Expired sessions are purged and,
// when the store is full, the session closest to expiry is evicted so memory stays bounded.
func (s *DashboardServer) issueSession(now time.Time) (string, time.Time, error) {
	id, err := newSessionID()
	if err != nil {
		return "", time.Time{}, err
	}

	s.authMu.Lock()
	defer s.authMu.Unlock()

	for h, exp := range s.sessions {
		if !now.Before(exp) {
			delete(s.sessions, h)
		}
	}
	if len(s.sessions) >= maxActiveSessions {
		var oldestHash [32]byte
		var oldestExp time.Time
		first := true
		for h, exp := range s.sessions {
			if first || exp.Before(oldestExp) {
				oldestHash, oldestExp, first = h, exp, false
			}
		}
		delete(s.sessions, oldestHash)
	}

	expires := now.Add(s.sessionTTL)
	s.sessions[sha256.Sum256([]byte(id))] = expires
	return id, expires, nil
}

func (s *DashboardServer) validSession(id string, now time.Time) bool {
	if id == "" {
		return false
	}
	h := sha256.Sum256([]byte(id))

	s.authMu.Lock()
	defer s.authMu.Unlock()

	exp, ok := s.sessions[h]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(s.sessions, h)
		return false
	}
	return true
}

func (s *DashboardServer) revokeSession(id string) {
	if id == "" {
		return
	}
	h := sha256.Sum256([]byte(id))
	s.authMu.Lock()
	delete(s.sessions, h)
	s.authMu.Unlock()
}

// SetLogger sets the logger used for server-side error details.
func (s *DashboardServer) SetLogger(l *zap.Logger) {
	if l != nil {
		s.logger = l
	}
}

func (s *DashboardServer) SetMetrics(m *metrics.DashboardMetrics) {
	if m != nil {
		s.metrics = m
	}
}

func (s *DashboardServer) Metrics() *metrics.DashboardMetrics {
	return s.metrics
}

func (s *DashboardServer) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", s.instrumentRoute("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	mux.HandleFunc("/", s.instrumentRootOrUnmatched(s.handleUI))
	mux.HandleFunc("/api/stats", s.instrumentRoute("/api/stats", s.guardGet(s.handleCachedStats)))
	mux.HandleFunc("/api/login", s.instrumentRoute("/api/login", s.handleLogin))
	mux.HandleFunc("/api/logout", s.instrumentRoute("/api/logout", s.handleLogout))
	mux.HandleFunc("/api/publisher/toggle", s.instrumentRoute("/api/publisher/toggle", s.guardPost(s.handleTogglePublisher)))
	mux.HandleFunc("/api/settlement/trigger", s.instrumentRoute("/api/settlement/trigger", s.guardPost(s.handleTriggerSettlement)))
	mux.HandleFunc("/api/dlq/replay", s.instrumentRoute("/api/dlq/replay", s.guardPost(s.handleReplayDLQ)))
	mux.HandleFunc("/api/dlq/inject", s.instrumentRoute("/api/dlq/inject", s.guardPost(s.handleInjectInvalidEvent)))
	mux.HandleFunc("/api/gateway/send", s.instrumentRoute("/api/gateway/send", s.guardPost(s.handleGatewaySendSingle)))
	mux.HandleFunc("/api/gateway/loadgen", s.instrumentRoute("/api/gateway/loadgen", s.guardPost(s.handleGatewayLoadGen)))
}

func (s *DashboardServer) instrumentRoute(routePattern string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.metrics.HTTPRequestsInFlight.Inc()
		defer s.metrics.HTTPRequestsInFlight.Dec()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)

		duration := time.Since(start).Seconds()
		s.metrics.HTTPRequestsTotal.WithLabelValues(r.Method, routePattern, strconv.Itoa(rec.status)).Inc()
		s.metrics.HTTPRequestDuration.WithLabelValues(r.Method, routePattern).Observe(duration)
	}
}

func (s *DashboardServer) instrumentRootOrUnmatched(rootHandler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			s.instrumentRoute(routeUnmatched, func(rw http.ResponseWriter, req *http.Request) {
				http.NotFound(rw, req)
			})(w, r)
			return
		}
		s.instrumentRoute("/", rootHandler)(w, r)
	}
}

// rejectCrossSite enforces POST and blocks cross-origin / cross-site browser requests (CSRF).
// It reports whether the request was rejected (a response has then already been written).
func rejectCrossSite(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		if u, err := url.Parse(origin); err != nil || !strings.EqualFold(u.Host, r.Host) {
			http.Error(w, "cross-origin request forbidden", http.StatusForbidden)
			return true
		}
	}
	if secSite := r.Header.Get("Sec-Fetch-Site"); secSite != "" &&
		!strings.EqualFold(secSite, "same-origin") &&
		!strings.EqualFold(secSite, "none") {
		http.Error(w, "cross-site request forbidden", http.StatusForbidden)
		return true
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// handleLogin exchanges DASHBOARD_ADMIN_TOKEN for a short-lived, HttpOnly, SameSite=Strict session.
func (s *DashboardServer) handleLogin(w http.ResponseWriter, r *http.Request) {
	if rejectCrossSite(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxLoginBodySize)
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"authenticated": false, "error": "invalid request body"})
		return
	}

	s.authMu.Lock()
	enabled := s.adminTokenSet
	expected := s.adminTokenHash
	s.authMu.Unlock()

	if !enabled {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"authenticated": false,
			"error":         "dashboard login is disabled: DASHBOARD_ADMIN_TOKEN is not configured",
		})
		return
	}

	provided := sha256.Sum256([]byte(strings.TrimSpace(req.Token)))
	if subtle.ConstantTimeCompare(provided[:], expected[:]) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"authenticated": false, "error": "invalid admin token"})
		return
	}

	sessionID, expires, err := s.issueSession(time.Now())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"authenticated": false, "error": "failed to create session"})
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     dashboardSessionCook,
		Value:    sessionID,
		Path:     "/",
		Expires:  expires,
		MaxAge:   int(time.Until(expires).Seconds()),
		HttpOnly: true,
		Secure:   s.cookieSecure || r.TLS != nil,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"expires_at":    expires.UTC().Format(time.RFC3339),
	})
}

func (s *DashboardServer) handleLogout(w http.ResponseWriter, r *http.Request) {
	if rejectCrossSite(w, r) {
		return
	}
	if cookie, err := r.Cookie(dashboardSessionCook); err == nil {
		s.revokeSession(cookie.Value)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     dashboardSessionCook,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   s.cookieSecure || r.TLS != nil,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, map[string]any{"authenticated": false})
}

// authenticate accepts either a valid X-API-Key header or a valid admin session cookie. It writes
// a 401 response and returns false otherwise.
func (s *DashboardServer) authenticate(w http.ResponseWriter, r *http.Request) bool {
	if providedKey := r.Header.Get("X-API-Key"); providedKey != "" {
		providedHash := sha256.Sum256([]byte(providedKey))
		if s.apiKey == "" || subtle.ConstantTimeCompare(providedHash[:], s.apiKeyHash[:]) != 1 {
			http.Error(w, "invalid X-API-Key", http.StatusUnauthorized)
			return false
		}
		return true
	}
	if cookie, err := r.Cookie(dashboardSessionCook); err == nil && cookie.Value != "" {
		if !s.validSession(cookie.Value, time.Now()) {
			http.Error(w, "invalid or expired dashboard session", http.StatusUnauthorized)
			return false
		}
		return true
	}
	http.Error(w, "authentication required", http.StatusUnauthorized)
	return false
}

func (s *DashboardServer) guardPost(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if rejectCrossSite(w, r) {
			return
		}
		if !s.authenticate(w, r) {
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxDashboardBodySize)
		next(w, r)
	}
}

// guardGet protects read endpoints that expose ledger data (balances, deposits, DLQ payloads).
func (s *DashboardServer) guardGet(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !s.authenticate(w, r) {
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		next(w, r)
	}
}

func (s *DashboardServer) invalidateReconCache() {
	s.reconMu.Lock()
	s.lastReconAt = time.Time{}
	s.reconMu.Unlock()
}

func (s *DashboardServer) StartNATSListener(ctx context.Context) error {
	if s.nc == nil {
		return errors.New("nats connection is nil")
	}

	_, err := s.nc.Subscribe("telemetry.depositor", func(msg *nats.Msg) {
		var tel DepositorTelemetry
		if err := json.Unmarshal(msg.Data, &tel); err != nil {
			return
		}
		tel.LastSeen = time.Now()

		s.mu.Lock()
		s.replicas[tel.InstanceID] = tel
		s.mu.Unlock()
	})
	if err != nil {
		return err
	}

	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				s.mu.Lock()
				for id, rep := range s.replicas {
					if now.Sub(rep.LastSeen) > 5*time.Second {
						delete(s.replicas, id)
					}
				}
				s.mu.Unlock()
			}
		}
	}()

	return nil
}

func sanitizeFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func (s *DashboardServer) queryPromScalar(ctx context.Context, baseURL, promQL string) (float64, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()

	qURL := fmt.Sprintf("%s/api/v1/query?query=%s", baseURL, url.QueryEscape(promQL))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, qURL, nil)
	if err != nil {
		return 0, false
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, false
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return 0, false
	}

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value []any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil || payload.Status != "success" {
		return 0, false
	}
	if len(payload.Data.Result) == 0 || len(payload.Data.Result[0].Value) < 2 {
		return 0, true
	}
	valStr, ok := payload.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, true
	}
	parsed, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, true
	}
	return sanitizeFloat(parsed), true
}

func (s *DashboardServer) fetchPromTargetsCount(ctx context.Context, baseURL string) (int, int, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL+"/api/v1/targets?state=active", nil)
	if err != nil {
		return 0, 0, false
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, 0, false
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return 0, 0, false
	}

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			ActiveTargets []struct {
				Health string `json:"health"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil || payload.Status != "success" {
		return 0, 0, false
	}

	total := len(payload.Data.ActiveTargets)
	upCount := 0
	for _, t := range payload.Data.ActiveTargets {
		if strings.EqualFold(t.Health, "up") {
			upCount++
		}
	}
	return upCount, total, true
}

func (s *DashboardServer) fetchPrometheusTelemetry(ctx context.Context) PrometheusTelemetry {
	s.promCacheMu.Lock()
	if !s.lastPromAt.IsZero() && time.Since(s.lastPromAt) < promCacheTTL {
		cached := s.cachedProm
		s.promCacheMu.Unlock()
		return cached
	}
	s.promCacheMu.Unlock()

	baseURL := s.prometheusURL
	upCount, totalTargets, ok := s.fetchPromTargetsCount(ctx, baseURL)
	if !ok && baseURL != "http://localhost:9090" {
		baseURL = "http://localhost:9090"
		upCount, totalTargets, ok = s.fetchPromTargetsCount(ctx, baseURL)
	}
	if !ok {
		return PrometheusTelemetry{Online: false}
	}

	type querySpec struct {
		expr string
		dest *float64
		ms   bool
	}

	var (
		tsdbSeries     float64
		gwRate1m       float64
		gwErrRatio1m   float64
		gwP50          float64
		gwP95          float64
		gwP99          float64
		pubAckP99      float64
		eventAgeP50    float64
		eventAgeP95    float64
		eventAgeP99    float64
		batchIngestP99 float64
		consumerLag    float64
		settlementAge  float64
	)

	specs := []querySpec{
		{expr: `sum(prometheus_tsdb_head_series)`, dest: &tsdbSeries, ms: false},
		{expr: `gateway:http_requests:rate1m`, dest: &gwRate1m, ms: false},
		{expr: `gateway:http_errors:ratio1m * 100`, dest: &gwErrRatio1m, ms: false},
		{expr: `histogram_quantile(0.50, sum by (le) (rate(gateway_http_request_duration_seconds_bucket{route="/v1/deposits"}[1m])))`, dest: &gwP50, ms: true},
		{expr: `histogram_quantile(0.95, sum by (le) (rate(gateway_http_request_duration_seconds_bucket{route="/v1/deposits"}[1m])))`, dest: &gwP95, ms: true},
		{expr: `gateway:http_request_duration_seconds:p99_1m`, dest: &gwP99, ms: true},
		{expr: `publisher:jetstream_publish_duration_seconds:p99_1m`, dest: &pubAckP99, ms: true},
		{expr: `histogram_quantile(0.50, sum by (le) (rate(depositor_event_age_seconds_bucket[1m])))`, dest: &eventAgeP50, ms: true},
		{expr: `histogram_quantile(0.95, sum by (le) (rate(depositor_event_age_seconds_bucket[1m])))`, dest: &eventAgeP95, ms: true},
		{expr: `depositor:event_age_seconds:p99_1m`, dest: &eventAgeP99, ms: true},
		{expr: `histogram_quantile(0.99, sum by (le) (rate(depositor_ingest_batch_duration_seconds_bucket[1m])))`, dest: &batchIngestP99, ms: true},
		{expr: `depositor:consumer_lag:messages`, dest: &consumerLag, ms: false},
		{expr: `depositor:time_since_last_settlement:seconds`, dest: &settlementAge, ms: false},
	}

	var wg sync.WaitGroup
	for i := range specs {
		sp := specs[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			val, _ := s.queryPromScalar(ctx, baseURL, sp.expr)
			if sp.ms {
				val *= 1000.0
			}
			*sp.dest = sanitizeFloat(val)
		}()
	}
	wg.Wait()

	snap := PrometheusTelemetry{
		Online:               true,
		TargetsUp:            upCount,
		TargetsTotal:         totalTargets,
		TSDBHeadSeries:       int64(tsdbSeries),
		GatewayReqRate1m:     gwRate1m,
		GatewayErrorRatio1m:  gwErrRatio1m,
		GatewayP50Ms:         gwP50,
		GatewayP95Ms:         gwP95,
		GatewayP99Ms:         gwP99,
		PubAckP99Ms:          pubAckP99,
		EventAgeP50Ms:        eventAgeP50,
		EventAgeP95Ms:        eventAgeP95,
		EventAgeP99Ms:        eventAgeP99,
		BatchIngestP99Ms:     batchIngestP99,
		DepositorConsumerLag: int64(consumerLag),
		LastSettlementAgeSec: settlementAge,
	}

	s.promCacheMu.Lock()
	s.cachedProm = snap
	s.lastPromAt = time.Now()
	s.promCacheMu.Unlock()

	return snap
}

func (s *DashboardServer) fetchPublisherTelemetry(ctx context.Context) []PublisherTelemetry {
	lookupCtx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()

	var candidateIPs []string
	if ips, err := net.DefaultResolver.LookupHost(lookupCtx, "tasks."+s.publisherHost); err == nil && len(ips) > 0 {
		candidateIPs = ips
	} else if ips, err := net.DefaultResolver.LookupHost(lookupCtx, s.publisherHost); err == nil && len(ips) > 0 {
		candidateIPs = ips
	} else {
		candidateIPs = []string{"127.0.0.1"}
	}

	seen := make(map[string]struct{}, len(candidateIPs))
	uniqueIPs := make([]string, 0, len(candidateIPs))
	for _, ip := range candidateIPs {
		if _, exists := seen[ip]; !exists {
			seen[ip] = struct{}{}
			uniqueIPs = append(uniqueIPs, ip)
		}
	}

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		results = make([]PublisherTelemetry, 0, len(uniqueIPs))
	)

	for _, ip := range uniqueIPs {
		targetIP := ip
		wg.Add(1)
		go func() {
			defer wg.Done()
			reqCtx, reqCancel := context.WithTimeout(ctx, 800*time.Millisecond)
			defer reqCancel()

			statsURL := fmt.Sprintf("http://%s/stats", net.JoinHostPort(targetIP, s.publisherPort))
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, statsURL, nil)
			if err != nil {
				return
			}
			resp, err := s.httpClient.Do(req)
			if err != nil {
				return
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != http.StatusOK {
				return
			}
			var snap PublisherTelemetry
			if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
				return
			}
			mu.Lock()
			results = append(results, snap)
			mu.Unlock()
		}()
	}

	wg.Wait()

	sort.Slice(results, func(i, j int) bool {
		return results[i].InstanceID < results[j].InstanceID
	})

	return results
}

func (s *DashboardServer) fetchGatewayTelemetry(ctx context.Context) GatewayTelemetry {
	lookupCtx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()

	var targetURLs []string
	if s.gatewayHost != "" && s.gatewayHost != "localhost" && net.ParseIP(s.gatewayHost) == nil {
		ips, err := net.DefaultResolver.LookupHost(lookupCtx, "tasks."+s.gatewayHost)
		if err != nil || len(ips) == 0 {
			ips, _ = net.DefaultResolver.LookupHost(lookupCtx, s.gatewayHost)
		}
		if len(ips) > 0 {
			seen := make(map[string]struct{}, len(ips))
			for _, ip := range ips {
				if _, ok := seen[ip]; !ok {
					seen[ip] = struct{}{}
					targetURLs = append(targetURLs, fmt.Sprintf("%s://%s/stats", s.gatewayScheme, net.JoinHostPort(ip, s.gatewayPort)))
				}
			}
		}
	}
	if len(targetURLs) == 0 {
		targetURLs = []string{s.gatewayURL + "/stats"}
	}

	sort.Strings(targetURLs)

	type scrapeResult struct {
		url  string
		snap GatewayTelemetry
		ok   bool
	}

	results := make([]scrapeResult, len(targetURLs))
	var wg sync.WaitGroup

	for i, u := range targetURLs {
		idx := i
		statsURL := u
		wg.Add(1)
		go func() {
			defer wg.Done()
			reqCtx, reqCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			defer reqCancel()

			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, statsURL, nil)
			if err != nil {
				return
			}
			// Gateway /stats requires the API key.
			req.Header.Set("X-API-Key", s.apiKey)
			resp, err := s.httpClient.Do(req)
			if err != nil {
				return
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != http.StatusOK {
				return
			}
			var snap GatewayTelemetry
			if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
				return
			}
			snap.Online = true
			results[idx] = scrapeResult{url: statsURL, snap: snap, ok: true}
		}()
	}

	wg.Wait()

	now := time.Now()
	var agg GatewayTelemetry

	s.gwCacheMu.Lock()
	defer s.gwCacheMu.Unlock()

	activeSet := make(map[string]struct{}, len(targetURLs))
	for i, u := range targetURLs {
		activeSet[u] = struct{}{}
		if results[i].ok {
			s.gwSnaps[u] = cachedGatewaySnap{
				snap:     results[i].snap,
				lastSeen: now,
			}
		}
	}

	for u, cached := range s.gwSnaps {
		_, stillInDNS := activeSet[u]
		if !stillInDNS || now.Sub(cached.lastSeen) > gatewaySnapGraceTTL {
			delete(s.gwSnaps, u)
			continue
		}

		snap := cached.snap
		agg.Online = true
		if snap.Ready {
			agg.Ready = true
		}
		if snap.MTLSEnabled {
			agg.MTLSEnabled = true
		}
		if snap.RateLimitRPS > 0 {
			agg.RateLimitRPS = snap.RateLimitRPS
			agg.RateLimitBurst = snap.RateLimitBurst
		}
		agg.TotalRequests += snap.TotalRequests
		agg.Accepted202 += snap.Accepted202
		agg.Duplicates += snap.Duplicates
		agg.BadRequest400 += snap.BadRequest400
		agg.Unauthorized401 += snap.Unauthorized401
		agg.PayloadLarge413 += snap.PayloadLarge413
		agg.RateLimited429 += snap.RateLimited429
		agg.UpstreamError5xx += snap.UpstreamError5xx
		agg.GRPCRetries += snap.GRPCRetries
	}

	return agg
}

// recentDepositWindows are tried in order until enough deposits are found. The previous query sorted
// by event_id (random UUIDs, i.e. not by time at all); filtering on processed_at lets the BRIN index
// from migration 000006 skip everything outside the window, so the sort only sees recent rows.
var recentDepositWindows = []string{"5 minutes", "1 hour", "1 day", "30 days"}

func (s *DashboardServer) queryRecentDeposits(ctx context.Context, limit int) []RecentDepositItem {
	const query = `
		SELECT
			ROW_NUMBER() OVER (ORDER BY processed_at DESC, event_id DESC) AS rn,
			event_id,
			user_id,
			currency,
			TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM amount::TEXT)),
			is_settled,
			TO_CHAR(processed_at, 'YYYY-MM-DD HH24:MI:SS')
		FROM deposits
		WHERE processed_at > now() - $1::interval
		ORDER BY processed_at DESC, event_id DESC
		LIMIT $2
	`
	var items []RecentDepositItem
	for _, window := range recentDepositWindows {
		rows, err := s.db.QueryContext(ctx, query, window, limit)
		if err != nil {
			return items
		}
		items = items[:0]
		for rows.Next() {
			var item RecentDepositItem
			if err := rows.Scan(&item.OrderNum, &item.EventID, &item.UserID, &item.Currency, &item.Amount, &item.IsSettled, &item.ProcessedAt); err == nil {
				items = append(items, item)
			}
		}
		_ = rows.Close()
		if len(items) >= limit {
			break
		}
	}
	return items
}

// collectStats builds one /api/stats snapshot.
func (s *DashboardServer) collectStats(r *http.Request) AggregatedResponse {
	s.mu.RLock()
	replicasList := make([]DepositorTelemetry, 0, len(s.replicas))
	var totalWorkers int
	var globalTPS float64
	var globalProc, globalFail, globalDup uint64

	for _, rep := range s.replicas {
		replicasList = append(replicasList, rep)
		totalWorkers += rep.WorkerCount
		globalTPS += rep.CurrentTPS
		globalProc += rep.ProcessedTotal
		globalFail += rep.FailedTotal
		globalDup += rep.DuplicatesTotal
	}
	s.mu.RUnlock()

	sort.Slice(replicasList, func(i, j int) bool {
		return replicasList[i].InstanceID < replicasList[j].InstanceID
	})

	var (
		gwTelemetry    GatewayTelemetry
		promTelemetry  PrometheusTelemetry
		publishersList []PublisherTelemetry
		telemetryWg    sync.WaitGroup
	)
	telemetryWg.Add(3)
	go func() {
		defer telemetryWg.Done()
		gwTelemetry = s.fetchGatewayTelemetry(r.Context())
	}()
	go func() {
		defer telemetryWg.Done()
		publishersList = s.fetchPublisherTelemetry(r.Context())
	}()
	go func() {
		defer telemetryWg.Done()
		promTelemetry = s.fetchPrometheusTelemetry(r.Context())
	}()

	var dbCount int64
	var recentDeposits []RecentDepositItem
	var balances []UserBalanceRow
	// Without a database there is no reconciliation result: never report "balanced" by default.
	reconReport := LedgerReconciliationReport{
		IsBalanced:      false,
		Status:          ReconciliationPending,
		TotalLedgerUSDT: "0",
		TotalLedgerBTC:  "0",
		TotalLedgerIRT:  "0",
		CheckedAt:       "—",
		Discrepancies:   []LedgerDiscrepancyItem{},
	}

	if s.db != nil {
		recentDeposits = s.queryRecentDeposits(r.Context(), 15)

		balRows, err := s.db.QueryContext(r.Context(), `
			SELECT user_id,
			       COALESCE(MAX(CASE WHEN currency='USDT' THEN balance END), 0)::TEXT,
			       COALESCE(MAX(CASE WHEN currency='BTC' THEN balance END), 0)::TEXT,
			       COALESCE(MAX(CASE WHEN currency='IRT' THEN balance END), 0)::TEXT,
			       TO_CHAR(MAX(updated_at), 'HH24:MI:SS')
			FROM balances
			GROUP BY user_id
			ORDER BY user_id ASC
		`)
		if err == nil {
			defer func() { _ = balRows.Close() }()
			for balRows.Next() {
				var b UserBalanceRow
				_ = balRows.Scan(&b.UserID, &b.USDT, &b.BTC, &b.IRT, &b.UpdatedAt)
				balances = append(balances, b)
			}
		}

		dbCount, reconReport = s.getReconciliationAndCount(r.Context(), globalProc)
		if dbCount > 0 && uint64(dbCount) > globalProc {
			globalProc = uint64(dbCount)
		}
	}

	dlqTotal, dlqItems := s.fetchDLQMessages(r.Context(), 15)
	telemetryWg.Wait()

	if recentDeposits == nil {
		recentDeposits = []RecentDepositItem{}
	}
	if balances == nil {
		balances = []UserBalanceRow{}
	}

	resp := AggregatedResponse{
		PublisherReplicas: len(publishersList),
		ActiveReplicas:    len(replicasList),
		TotalWorkers:      totalWorkers,
		GlobalTPS:         globalTPS,
		GlobalProcessed:   globalProc,
		GlobalFailed:      globalFail,
		GlobalDuplicate:   globalDup,
		DBTotalDeposits:   dbCount,
		DBSettledDeposits: reconReport.SettledCount,
		DBPendingDeposits: reconReport.PendingCount,
		DLQTotalCount:     dlqTotal,
		PublishEnabled:    s.publishEnabled.Load(),
		SimulationAllowed: s.simulationAllowed.Load(),
		Gateway:           gwTelemetry,
		Prometheus:        promTelemetry,
		Reconciliation:    reconReport,
		Publishers:        publishersList,
		Replicas:          replicasList,
		RecentDeposits:    recentDeposits,
		DLQMessages:       dlqItems,
		Balances:          balances,
	}
	return resp
}

// handleCachedStats serves /api/stats from a snapshot that is rebuilt at most once per
// statsCacheTTL. Building a snapshot fans out to Postgres, JetStream (up to 64 DLQ reads),
// Prometheus and every gateway/publisher replica; concurrent pollers wait for one build and share
// it instead of multiplying that load.
func (s *DashboardServer) handleCachedStats(w http.ResponseWriter, r *http.Request) {
	s.statsMu.Lock()
	if s.statsBody == nil || time.Since(s.statsBuiltAt) >= statsCacheTTL {
		// Detached from the caller: a client that disconnects must not leave a half-built snapshot.
		buildCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp := s.collectStats(r.WithContext(buildCtx))
		cancel()
		body, err := json.Marshal(resp)
		if err != nil {
			s.statsMu.Unlock()
			http.Error(w, "failed to encode stats", http.StatusInternalServerError)
			return
		}
		s.statsBody = body
		s.statsBuiltAt = time.Now()
	}
	body := s.statsBody
	s.statsMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

func (s *DashboardServer) getReconciliationAndCount(ctx context.Context, currentGlobalProc uint64) (int64, LedgerReconciliationReport) {
	s.reconMu.Lock()
	defer s.reconMu.Unlock()

	if !s.lastReconAt.IsZero() {
		elapsed := time.Since(s.lastReconAt)
		if currentGlobalProc == s.lastReconProc && s.cachedRecon.PendingCount == 0 && elapsed < 3*time.Second {
			return s.cachedDBCount, s.cachedRecon
		}
		if s.cachedDBCount >= 50_000 && currentGlobalProc != s.lastReconProc && elapsed < 5*time.Second {
			return s.cachedDBCount, s.cachedRecon
		}
	}

	dbCount, report, err := s.runLedgerReconciliationSinglePass(ctx)
	if err != nil {
		if !s.lastReconAt.IsZero() {
			return s.cachedDBCount, s.cachedRecon
		}
		return 0, report
	}

	s.cachedDBCount = dbCount
	s.cachedRecon = report
	s.lastReconAt = time.Now()
	s.lastReconProc = currentGlobalProc
	return dbCount, report
}

func (s *DashboardServer) runLedgerReconciliationSinglePass(ctx context.Context) (int64, LedgerReconciliationReport, error) {
	report := LedgerReconciliationReport{
		IsBalanced:      false,
		TotalLedgerUSDT: "0",
		TotalLedgerBTC:  "0",
		TotalLedgerIRT:  "0",
		CheckedAt:       time.Now().Format("15:04:05"),
		Discrepancies:   []LedgerDiscrepancyItem{},
	}
	var totalCount int64

	const unifiedReconQuery = `
		WITH pending_by_user AS (
			SELECT
				user_id,
				currency,
				COUNT(*)::BIGINT AS pending_tx_count
			FROM deposits
			WHERE is_settled = FALSE
			GROUP BY user_id, currency
		),
		all_deposits AS (
			SELECT
				COALESCE(s.user_id, p.user_id) AS user_id,
				COALESCE(s.currency, p.currency) AS currency,
				(COALESCE(s.settled_count, 0) + COALESCE(p.pending_tx_count, 0))::BIGINT AS tx_count,
				COALESCE(s.settled_count, 0)::BIGINT AS settled_tx_count,
				COALESCE(p.pending_tx_count, 0)::BIGINT AS pending_tx_count,
				COALESCE(s.settled_amount, 0) AS settled_amount
			FROM ledger_settled_summary s
			FULL OUTER JOIN pending_by_user p
				ON p.user_id = s.user_id AND p.currency = s.currency
		),
		summary AS (
			SELECT
				COALESCE(SUM(tx_count), 0)::BIGINT AS total_count,
				COALESCE(SUM(settled_tx_count), 0)::BIGINT AS settled_count,
				COALESCE(SUM(pending_tx_count), 0)::BIGINT AS pending_count,
				COALESCE(SUM(CASE WHEN currency = 'USDT' THEN settled_amount END), 0)::TEXT AS total_usdt,
				COALESCE(SUM(CASE WHEN currency = 'BTC'  THEN settled_amount END), 0)::TEXT AS total_btc,
				COALESCE(SUM(CASE WHEN currency = 'IRT'  THEN settled_amount END), 0)::TEXT AS total_irt
			FROM all_deposits
		)
		SELECT total_count, settled_count, pending_count, total_usdt, total_btc, total_irt
		FROM summary
	`
	if err := s.db.QueryRowContext(ctx, unifiedReconQuery).Scan(
		&totalCount,
		&report.SettledCount,
		&report.PendingCount,
		&report.TotalLedgerUSDT,
		&report.TotalLedgerBTC,
		&report.TotalLedgerIRT,
	); err != nil {
		return 0, report, err
	}

	// Balances are never compared with ledger_settled_summary here: both are written by the same
	// settlement statement, so such a check cannot fail. The verdict comes from the depositor's
	// independent reconciliation against SUM(deposits.amount) of settled deposits.
	const latestRunQuery = `
		SELECT checked_at, discrepancy_count, summary_drift_count, discrepancies::TEXT
		FROM ledger_reconciliation_runs
		ORDER BY id DESC
		LIMIT 1
	`
	var (
		checkedAt    time.Time
		driftCount   int
		detailsJSON  string
		discrepCount int
	)
	err := s.db.QueryRowContext(ctx, latestRunQuery).Scan(&checkedAt, &discrepCount, &driftCount, &detailsJSON)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		report.Status = ReconciliationPending
		report.CheckedAt = "—"
		return totalCount, report, nil
	case err != nil:
		return 0, report, err
	}

	report.CheckedAt = checkedAt.Local().Format("15:04:05")
	report.DiscrepancyCount = discrepCount
	report.SummaryDriftCount = driftCount
	if detailsJSON != "" {
		if err := json.Unmarshal([]byte(detailsJSON), &report.Discrepancies); err != nil {
			return 0, report, fmt.Errorf("decoding reconciliation details: %w", err)
		}
	}

	switch {
	case discrepCount > 0 || driftCount > 0:
		report.Status = ReconciliationDiscrepancy
	case time.Since(checkedAt) > maxReconciliationAge:
		report.Status = ReconciliationStale
	default:
		report.Status = ReconciliationOK
	}
	report.IsBalanced = report.Status == ReconciliationOK
	return totalCount, report, nil
}

func (s *DashboardServer) handleTriggerSettlement(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "database not available", http.StatusServiceUnavailable)
		return
	}

	var totalSettled int64
	for {
		var batchSettled int64
		err := s.db.QueryRowContext(r.Context(), "SELECT settle_pending_deposits(100000)").Scan(&batchSettled)
		if err != nil {
			s.internalError(w, "settlement failed", err)
			return
		}
		if batchSettled < 0 {
			// -1: a depositor replica is settling right now; nothing was done by this request.
			if totalSettled == 0 {
				writeJSON(w, http.StatusConflict, map[string]any{
					"settled": false,
					"error":   "a settlement run is already in progress; try again shortly",
				})
				return
			}
			break
		}
		totalSettled += batchSettled
		if batchSettled < 100000 {
			break
		}
	}

	s.invalidateReconCache()

	writeJSON(w, http.StatusOK, map[string]any{
		"settled":       true,
		"settled_count": totalSettled,
	})
}

// internalError logs the real error and returns a generic message: database, broker and network
// error texts (hosts, SQL, constraint names) must not reach the browser.
func (s *DashboardServer) internalError(w http.ResponseWriter, public string, err error) {
	if s.logger != nil {
		s.logger.Error(public, zap.Error(err))
	}
	writeJSON(w, http.StatusInternalServerError, map[string]any{"error": public})
}

func (s *DashboardServer) fetchDLQMessages(ctx context.Context, limit int) (uint64, []DLQInspectorItem) {
	items := []DLQInspectorItem{}
	if s.js == nil {
		return 0, items
	}

	stream, err := s.js.Stream(ctx, streamDepositsDLQ)
	if err != nil {
		return 0, items
	}

	info, err := stream.Info(ctx)
	if err != nil {
		return 0, items
	}

	totalMsgs := info.State.Msgs
	if totalMsgs == 0 || info.State.LastSeq == 0 {
		return 0, items
	}

	count := 0
	probes := 0
	const maxSequenceProbes = 64

	for seq := info.State.LastSeq; seq >= info.State.FirstSeq && count < limit && probes < maxSequenceProbes; seq-- {
		probes++
		rawMsg, err := stream.GetMsg(ctx, seq)
		if err == nil {
			var parsed struct {
				EventID        string    `json:"event_id"`
				ErrorCode      string    `json:"error_code"`
				SourceStream   string    `json:"source_stream"`
				Subject        string    `json:"subject"`
				StreamSequence uint64    `json:"stream_sequence"`
				OriginalEvent  string    `json:"original_event"`
				Reason         string    `json:"reason"`
				Timestamp      time.Time `json:"timestamp"`
			}

			if err := json.Unmarshal(rawMsg.Data, &parsed); err == nil {
				items = append(items, DLQInspectorItem{
					DLQSequence:    rawMsg.Sequence,
					EventID:        parsed.EventID,
					ErrorCode:      parsed.ErrorCode,
					SourceStream:   parsed.SourceStream,
					Subject:        parsed.Subject,
					StreamSequence: parsed.StreamSequence,
					OriginalEvent:  parsed.OriginalEvent,
					Reason:         parsed.Reason,
					Timestamp:      parsed.Timestamp.Format("2006-01-02 15:04:05"),
				})
				count++
			}
		}

		if seq == 0 {
			break
		}
	}

	return totalMsgs, items
}

func validateReplayPayload(rawPayload string) (string, []byte, error) {
	trimmed := strings.TrimSpace(rawPayload)
	if trimmed == "" {
		return "", nil, fmt.Errorf("payload cannot be empty")
	}

	var raw struct {
		EventID   string          `json:"event_id"`
		UserID    int             `json:"user_id"`
		Currency  string          `json:"currency"`
		Amount    json.RawMessage `json:"amount"`
		CreatedAt string          `json:"created_at"`
	}

	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return "", nil, fmt.Errorf("malformed JSON or unknown fields: %w", err)
	}
	if dec.More() || dec.Decode(&struct{}{}) != io.EOF {
		return "", nil, fmt.Errorf("unexpected trailing data after JSON object")
	}

	var amountStr string
	if err := json.Unmarshal(raw.Amount, &amountStr); err != nil {
		return "", nil, fmt.Errorf("amount must be a JSON string")
	}

	var createdAt time.Time
	if strings.TrimSpace(raw.CreatedAt) == "" {
		createdAt = time.Now().UTC()
	} else {
		parsedTime, err := time.Parse(time.RFC3339, strings.TrimSpace(raw.CreatedAt))
		if err != nil {
			return "", nil, fmt.Errorf("created_at must be a valid RFC3339 timestamp")
		}
		createdAt = parsedTime.UTC()
	}

	validated, err := domain.NewValidatedDepositEvent(
		strings.TrimSpace(raw.EventID),
		raw.UserID,
		raw.Currency,
		amountStr,
		createdAt,
	)
	if err != nil {
		return "", nil, err
	}

	normalized, err := json.Marshal(struct {
		EventID   string `json:"event_id"`
		UserID    int    `json:"user_id"`
		Currency  string `json:"currency"`
		Amount    string `json:"amount"`
		CreatedAt string `json:"created_at"`
	}{
		EventID:   validated.EventID,
		UserID:    validated.UserID,
		Currency:  validated.Currency,
		Amount:    validated.Amount.String(),
		CreatedAt: validated.CreatedAt.Format(time.RFC3339),
	})
	if err != nil {
		return "", nil, err
	}

	return validated.EventID, normalized, nil
}

func (s *DashboardServer) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DLQSequence uint64 `json:"dlq_sequence"`
		NewPayload  string `json:"new_payload"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// A replay must correct an existing DLQ entry; it is not a generic "publish any deposit" API.
	if req.DLQSequence == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"replayed": false, "error": "dlq_sequence is required"})
		return
	}

	if s.js == nil {
		http.Error(w, "jetstream not available", http.StatusServiceUnavailable)
		return
	}

	eventID, normalizedPayload, err := validateReplayPayload(req.NewPayload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"replayed": false,
			"error":    err.Error(),
		})
		return
	}

	dlqStream, err := s.js.Stream(r.Context(), streamDepositsDLQ)
	if err != nil {
		http.Error(w, "dead-letter stream not available", http.StatusServiceUnavailable)
		return
	}
	if _, err := dlqStream.GetMsg(r.Context(), req.DLQSequence); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"replayed": false,
			"error":    fmt.Sprintf("dead-letter message #%d not found", req.DLQSequence),
		})
		return
	}

	payloadSum := sha256.Sum256(normalizedPayload)
	replayMsgID := fmt.Sprintf("replay-dlq-%d-%s-%x", req.DLQSequence, eventID, payloadSum[:4])

	ack, err := s.js.Publish(
		r.Context(),
		subjectDepositEvents,
		normalizedPayload,
		jetstream.WithMsgID(replayMsgID),
	)
	if err != nil {
		s.internalError(w, "failed to publish the replayed event", err)
		return
	}

	var deleteWarning string
	if delErr := dlqStream.DeleteMsg(r.Context(), req.DLQSequence); delErr != nil {
		s.logger.Warn("Replayed event published but DLQ entry not deleted", zap.Uint64("dlq_sequence", req.DLQSequence), zap.Error(delErr))
		deleteWarning = "the event was replayed but the DLQ entry could not be deleted; delete it manually"
	}

	s.invalidateReconCache()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"replayed":       true,
		"dlq_sequence":   req.DLQSequence,
		"new_stream_seq": ack.Sequence,
		"delete_warning": deleteWarning,
	})
}

func (s *DashboardServer) handleInjectInvalidEvent(w http.ResponseWriter, r *http.Request) {
	if s.js == nil {
		http.Error(w, "jetstream not available", http.StatusServiceUnavailable)
		return
	}

	badEventID := fmt.Sprintf("evt-poison-%d", time.Now().UnixNano()%100000)
	poisonPayload := fmt.Sprintf(
		`{"event_id":%q,"user_id":7,"currency":"DOGE","amount":"250.00","created_at":%q}`,
		badEventID,
		time.Now().UTC().Format(time.RFC3339),
	)

	_, err := s.js.Publish(r.Context(), subjectDepositEvents, []byte(poisonPayload), jetstream.WithMsgID(badEventID))
	if err != nil {
		s.internalError(w, "internal error", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"injected_event_id": badEventID})
}

func (s *DashboardServer) handleTogglePublisher(w http.ResponseWriter, _ *http.Request) {
	if !s.simulationAllowed.Load() {
		writeJSON(w, http.StatusForbidden, map[string]any{
			"publish_enabled": false,
			"error":           "simulated deposit generator is disabled (ALLOW_SIMULATED_DEPOSITS=false)",
		})
		return
	}
	newState := !s.publishEnabled.Load()
	s.publishEnabled.Store(newState)

	payload, _ := json.Marshal(map[string]bool{"publish_enabled": newState})
	if s.nc != nil {
		_ = s.nc.Publish("control.publisher", payload)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"publish_enabled": newState})
}

func (s *DashboardServer) handleGatewaySendSingle(w http.ResponseWriter, r *http.Request) {
	var input struct {
		UserID         int    `json:"user_id"`
		Currency       string `json:"currency"`
		Amount         string `json:"amount"`
		IdempotencyKey string `json:"idempotency_key"`
		UseWrongAPIKey bool   `json:"use_wrong_api_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}

	bodyBytes, err := json.Marshal(struct {
		UserID   int    `json:"user_id"`
		Currency string `json:"currency"`
		Amount   string `json:"amount"`
	}{
		UserID:   input.UserID,
		Currency: input.Currency,
		Amount:   input.Amount,
	})
	if err != nil {
		s.internalError(w, "internal error", err)
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.gatewayURL+"/v1/deposits", bytes.NewReader(bodyBytes))
	if err != nil {
		s.internalError(w, "internal error", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if input.UseWrongAPIKey {
		req.Header.Set("X-API-Key", "invalid-key-for-test")
	} else {
		req.Header.Set("X-API-Key", s.apiKey)
	}
	req.Header.Set("Idempotency-Key", input.IdempotencyKey)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		s.logger.Warn("Gateway request from dashboard failed", zap.Error(err))
		_ = json.NewEncoder(w).Encode(map[string]any{"http_status": 503, "error": "gateway unreachable"})
		return
	}
	defer func() { _ = resp.Body.Close() }()

	var rawBody any
	_ = json.NewDecoder(resp.Body).Decode(&rawBody)

	s.invalidateReconCache()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"http_status": resp.StatusCode,
		"response":    rawBody,
	})
}

func (s *DashboardServer) handleGatewayLoadGen(w http.ResponseWriter, r *http.Request) {
	if !s.loadgenRunning.CompareAndSwap(false, true) {
		http.Error(w, "a loadgen job is already in progress", http.StatusConflict)
		return
	}
	defer s.loadgenRunning.Store(false)

	var cfg struct {
		Requests    int    `json:"requests"`
		Concurrency int    `json:"concurrency"`
		Mode        string `json:"mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if cfg.Requests <= 0 || cfg.Requests > 5000 {
		cfg.Requests = 200
	}
	if cfg.Concurrency <= 0 || cfg.Concurrency > 300 {
		cfg.Concurrency = 50
	}

	runPrefix := time.Now().UnixNano()
	sharedKey := fmt.Sprintf("storm-key-%d", runPrefix)
	jobs := make(chan int, cfg.Requests)
	for i := 1; i <= cfg.Requests; i++ {
		jobs <- i
	}
	close(jobs)

	var s202, sDup, s429, s4xx, s5xx atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup

	currencies := []string{"USDT", "BTC", "IRT"}
	amounts := map[string]string{"USDT": "25.50", "BTC": "0.0025", "IRT": "500000"}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency * 2,
			MaxIdleConnsPerHost: cfg.Concurrency * 2,
			IdleConnTimeout:     30 * time.Second,
			TLSClientConfig:     s.gatewayTLS,
		},
	}
	defer client.CloseIdleConnections()

	targetURL := s.gatewayURL + "/v1/deposits"

	for i := 0; i < cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := range jobs {
				idemKey := fmt.Sprintf("ui-loadgen-%d-%d", runPrefix, seq)
				userID := (seq % 20) + 1
				cur := currencies[seq%len(currencies)]
				amt := amounts[cur]

				if cfg.Mode == "same_key" {
					idemKey = sharedKey
					userID = 7
					cur = "USDT"
					amt = "125.50"
				}

				bodyBytes := []byte(fmt.Sprintf(`{"user_id":%d,"currency":%q,"amount":%q}`, userID, cur, amt))
				req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, targetURL, bytes.NewReader(bodyBytes))
				if err != nil {
					s5xx.Add(1)
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-API-Key", s.apiKey)
				req.Header.Set("Idempotency-Key", idemKey)

				resp, err := client.Do(req)
				if err != nil {
					s5xx.Add(1)
					continue
				}
				var parsed struct {
					Duplicate bool `json:"duplicate"`
				}
				_ = json.NewDecoder(resp.Body).Decode(&parsed)
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				switch resp.StatusCode {
				case http.StatusAccepted:
					s202.Add(1)
					if parsed.Duplicate {
						sDup.Add(1)
					}
				case http.StatusTooManyRequests:
					s429.Add(1)
				case http.StatusBadRequest, http.StatusUnauthorized, http.StatusRequestEntityTooLarge:
					s4xx.Add(1)
				default:
					s5xx.Add(1)
				}
			}
		}()
	}

	wg.Wait()
	s.invalidateReconCache()

	elapsed := time.Since(start)
	elapsedSec := elapsed.Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 0.001
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"requests":     cfg.Requests,
		"elapsed_ms":   elapsed.Milliseconds(),
		"rps":          float64(cfg.Requests) / elapsedSec,
		"accepted_202": s202.Load(),
		"duplicates":   sDup.Load(),
		"limited_429":  s429.Load(),
		"client_4xx":   s4xx.Load(),
		"server_5xx":   s5xx.Load(),
	})
}

// dashboardCSP limits where the page may load code from and talk to. Scripts only come from this
// origin and the two pinned CDNs; the page can only call back to its own origin (connect-src) and
// cannot be framed. 'unsafe-inline' is still required by the inline script/handlers of the page
// and by the Tailwind Play CDN, which injects generated styles at runtime.
const dashboardCSP = "default-src 'self'; " +
	"script-src 'self' 'unsafe-inline' https://cdn.tailwindcss.com https://cdn.jsdelivr.net; " +
	"style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://fonts.googleapis.com; " +
	"font-src 'self' data: https://cdn.jsdelivr.net https://fonts.gstatic.com; " +
	"img-src 'self' data:; " +
	"connect-src 'self'; " +
	"object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"

// handleUI serves the dashboard page. It never grants a session: mutating actions require an
// explicit POST /api/login with DASHBOARD_ADMIN_TOKEN (or an X-API-Key header).
func (s *DashboardServer) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Security-Policy", dashboardCSP)
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

//nolint:staticcheck // ST1018: Persian ZWNJ characters are intentionally used in the embedded UI template.
const dashboardHTML = `<!DOCTYPE html>
<html lang="fa" dir="rtl">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Enterprise Cluster Dashboard — Deposit Processor</title>
<!-- Third-party assets are pinned to exact versions with Subresource Integrity (the Tailwind Play
     CDN is only version-pinned: it serves no SRI-able static build). See dashboardCSP. -->
<script src="https://cdn.tailwindcss.com/3.4.17"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.6.3/dist/chart.umd.min.js" integrity="sha256-qnKBpGsr7nLVfYf3EP99TghbbERoGw63lVbdJRPJbqg=" crossorigin="anonymous"></script>
<script src="https://cdn.jsdelivr.net/npm/lucide@1.92.0/dist/umd/lucide.min.js" integrity="sha256-KYVtcSHUPQdMv5Ck9VW79aNbloeS7p9A0AcO4EFPJrg=" crossorigin="anonymous"></script>
<link href="https://cdn.jsdelivr.net/gh/rastikerdar/vazirmatn@v33.003/Vazirmatn-font-face.css" integrity="sha256-Ce2n2f0LHJi13zHXyGYVFEnJHNbUttI6XwsXU2zMfXA=" crossorigin="anonymous" rel="stylesheet" type="text/css" />
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@500;600;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    color-scheme: light;
  }
  body {
    font-family: 'Vazirmatn', -apple-system, BlinkMacSystemFont, sans-serif;
    background-color: #f4f7fb;
    background-image:
      radial-gradient(at 0% 0%, rgba(56, 189, 248, 0.09) 0px, transparent 45%),
      radial-gradient(at 100% 0%, rgba(99, 102, 241, 0.08) 0px, transparent 45%),
      radial-gradient(at 50% 100%, rgba(16, 185, 129, 0.07) 0px, transparent 50%);
    background-attachment: fixed;
    color: #0f172a;
  }
  .ltr-num {
    direction: ltr;
    display: inline-block;
    font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  }
  .glass-card {
    background: rgba(255, 255, 255, 0.88);
    backdrop-filter: blur(16px);
    -webkit-backdrop-filter: blur(16px);
    border: 1px solid rgba(226, 232, 240, 0.9);
    box-shadow: 0 10px 30px -10px rgba(15, 23, 42, 0.05), 0 4px 6px -4px rgba(15, 23, 42, 0.03);
    transition: all 0.28s cubic-bezier(0.16, 1, 0.3, 1);
  }
  .glass-card:hover {
    box-shadow: 0 20px 35px -12px rgba(15, 23, 42, 0.08), 0 6px 12px -6px rgba(15, 23, 42, 0.04);
    border-color: rgba(203, 213, 225, 1);
  }
  .metric-card {
    position: relative;
    overflow: hidden;
  }
  .metric-card:hover {
    transform: translateY(-3px);
  }
  @keyframes fadeInUp {
    from { opacity: 0; transform: translateY(14px); }
    to { opacity: 1; transform: translateY(0); }
  }
  .animate-section {
    animation: fadeInUp 0.5s cubic-bezier(0.16, 1, 0.3, 1) forwards;
  }
  .delay-1 { animation-delay: 0.05s; }
  .delay-2 { animation-delay: 0.1s; }
  .delay-3 { animation-delay: 0.15s; }
  .delay-4 { animation-delay: 0.2s; }
  .delay-5 { animation-delay: 0.25s; }

  @keyframes pulseRing {
    0% { transform: scale(0.85); opacity: 0.8; }
    70% { transform: scale(2.1); opacity: 0; }
    100% { transform: scale(2.1); opacity: 0; }
  }
  .pulse-dot::before {
    content: '';
    position: absolute;
    inset: 0;
    border-radius: 9999px;
    background-color: inherit;
    animation: pulseRing 2s cubic-bezier(0.4, 0, 0.6, 1) infinite;
  }

  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: #f1f5f9; border-radius: 8px; }
  ::-webkit-scrollbar-thumb { background: #cbd5e1; border-radius: 8px; }
  ::-webkit-scrollbar-thumb:hover { background: #94a3b8; }
</style>
</head>
<body class="min-h-screen p-4 md:p-6 lg:p-8 selection:bg-indigo-100 selection:text-indigo-900">

<div id="toastContainer" class="fixed bottom-5 left-5 z-50 flex flex-col gap-2.5 pointer-events-none"></div>

<div class="max-w-[1440px] mx-auto space-y-6">

  <!-- Top Header Banner -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section relative overflow-hidden">
    <div class="absolute top-0 right-0 left-0 h-1.5 bg-gradient-to-r from-indigo-500 via-sky-500 to-emerald-500"></div>
    <div class="flex flex-col xl:flex-row items-start xl:items-center justify-between gap-5">
      
      <div class="flex items-center gap-4">
        <div class="relative w-14 h-14 rounded-2xl bg-gradient-to-br from-indigo-600 to-sky-500 flex items-center justify-center text-white shadow-lg shadow-indigo-500/25 shrink-0">
          <i data-lucide="cpu" class="w-7 h-7"></i>
          <span class="absolute -bottom-1 -right-1 w-4 h-4 rounded-full bg-emerald-500 border-2 border-white"></span>
        </div>
        <div>
          <div class="flex flex-wrap items-center gap-2.5">
            <h1 class="text-lg md:text-xl font-black text-slate-900 tracking-tight">مرکز کنترل مانیتورینگ خوشه‌ای</h1>
            <span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-indigo-50 text-indigo-700 border border-indigo-200/80">
              <span class="relative w-2 h-2 rounded-full bg-indigo-600 pulse-dot"></span>
              Cluster Control Center
            </span>
          </div>
          <p class="text-xs text-slate-500 mt-1.5 flex flex-wrap items-center gap-2 font-medium">
            <span class="inline-flex items-center gap-1 text-slate-600"><i data-lucide="shield" class="w-3.5 h-3.5 text-indigo-500"></i> REST Gateway + gRPC</span>
            <span class="text-slate-300">•</span>
            <span class="inline-flex items-center gap-1 text-slate-600"><i data-lucide="network" class="w-3.5 h-3.5 text-sky-500"></i> NATS JetStream</span>
            <span class="text-slate-300">•</span>
            <span class="inline-flex items-center gap-1 text-slate-600"><i data-lucide="flame" class="w-3.5 h-3.5 text-orange-500"></i> Prometheus TSDB</span>
            <span class="text-slate-300">•</span>
            <span class="inline-flex items-center gap-1 text-slate-600"><i data-lucide="shield-check" class="w-3.5 h-3.5 text-emerald-500"></i> Automated Ledger Audit</span>
          </p>
        </div>
      </div>

      <div class="flex flex-wrap items-center gap-3 w-full xl:w-auto justify-end">
        <button onclick="triggerSettlementNow()" class="group px-4 py-2.5 rounded-2xl text-xs font-bold transition-all duration-200 bg-teal-50 text-teal-800 border border-teal-200 hover:bg-teal-600 hover:text-white hover:border-teal-600 hover:shadow-lg hover:shadow-teal-500/20 flex items-center gap-2 cursor-pointer active:scale-95">
          <i data-lucide="check-check" class="w-4 h-4 text-teal-600 group-hover:text-white transition-colors"></i>
          <span>تسویه فوری دسته‌ای (Settle Now)</span>
        </button>

        <button onclick="injectPoisonMessage()" class="group px-4 py-2.5 rounded-2xl text-xs font-bold transition-all duration-200 bg-amber-50 text-amber-800 border border-amber-200 hover:bg-amber-500 hover:text-white hover:border-amber-500 hover:shadow-lg hover:shadow-amber-500/20 flex items-center gap-2 cursor-pointer active:scale-95">
          <i data-lucide="flask-conical" class="w-4 h-4 text-amber-600 group-hover:text-white transition-colors"></i>
          <span>تزریق پیام خراب (Poison Pill)</span>
        </button>

        <button id="pubBtn" onclick="togglePublisher()" class="px-4 py-2.5 rounded-2xl text-xs font-bold transition-all duration-200 shadow-sm flex items-center gap-2 cursor-pointer bg-emerald-600 text-white hover:bg-emerald-700 hover:shadow-lg hover:shadow-emerald-600/20 active:scale-95">
          <i data-lucide="play" class="w-4 h-4"></i>
          <span>Publisher: Running</span>
        </button>

        <div class="bg-gradient-to-br from-slate-900 to-slate-800 text-white px-5 py-2.5 rounded-2xl flex items-center gap-3 shadow-md shadow-slate-900/10 border border-slate-700">
          <div class="w-9 h-9 rounded-xl bg-emerald-500/20 border border-emerald-400/30 flex items-center justify-center text-emerald-400">
            <i data-lucide="gauge" class="w-5 h-5"></i>
          </div>
          <div class="text-right">
            <span class="text-[10px] text-slate-300 block font-medium">سرعت خوشه (Cluster TPS)</span>
            <span id="tps" class="text-base font-extrabold text-emerald-400 ltr-num tracking-tight">0 TPS</span>
          </div>
        </div>
      </div>

    </div>
  </div>

  <!-- Live Prometheus Observability & Latency Quantiles Panel -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section delay-1 border-orange-200/70">
    <div class="flex flex-col lg:flex-row justify-between items-start lg:items-center mb-5 gap-3 pb-4 border-b border-slate-100">
      <div class="flex items-start gap-3.5">
        <div class="w-11 h-11 rounded-2xl bg-orange-50 border border-orange-200/80 text-orange-600 flex items-center justify-center shrink-0 mt-0.5">
          <i data-lucide="flame" class="w-5 h-5"></i>
        </div>
        <div>
          <div class="flex flex-wrap items-center gap-2">
            <h2 class="font-extrabold text-slate-900 text-base">دیده‌بانی زنده پرومتئوس و صدک‌های تأخیر (Prometheus Live Metrics & Quantiles)</h2>
            <span id="promOnlineBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200 ltr-num">
              Prometheus: Connecting...
            </span>
            <span id="promSeriesBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-indigo-50 text-indigo-700 border border-indigo-200 ltr-num">
              TSDB Series: 0
            </span>
          </div>
          <p class="text-xs text-slate-500 mt-1">
            استعلام خودکار کوئری‌های PromQL و Recording Rules از موتور Prometheus بدون نیاز به نوشتن دستی کوئری
          </p>
        </div>
      </div>

      <div class="flex flex-wrap gap-2">
        <a href="http://localhost:3030" target="_blank" rel="noopener" class="px-3.5 py-2 rounded-xl text-xs font-bold bg-orange-600 text-white hover:bg-orange-700 transition shadow-sm flex items-center gap-1.5">
          <i data-lucide="bar-chart-3" class="w-3.5 h-3.5"></i>
          <span>باز کردن داشبورد Grafana (:3030)</span>
        </a>
        <a href="http://localhost:3030/alerting/list" target="_blank" rel="noopener" class="px-3.5 py-2 rounded-xl text-xs font-bold bg-slate-800 text-white hover:bg-slate-900 transition shadow-sm flex items-center gap-1.5">
          <i data-lucide="bell" class="w-3.5 h-3.5"></i>
          <span>هشدارها در Grafana (:3030)</span>
        </a>
      </div>
    </div>

    <div class="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-8 gap-3">
      <div class="bg-indigo-50/60 border border-indigo-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-indigo-700 block font-semibold">Gateway p50 / p95</span>
        <span id="promGwP50P95" class="text-sm font-black text-indigo-900 ltr-num mt-1">0.0 / 0.0 ms</span>
      </div>
      <div class="bg-purple-50/60 border border-purple-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-purple-700 block font-semibold">Gateway p99 Latency</span>
        <span id="promGwP99" class="text-base font-black text-purple-800 ltr-num mt-0.5">0.0 ms</span>
      </div>
      <div class="bg-sky-50/60 border border-sky-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-sky-700 block font-semibold">تأخیر کل مسیر (p50/p95)</span>
        <span id="promAgeP50P95" class="text-sm font-black text-sky-900 ltr-num mt-1">0.0 / 0.0 ms</span>
      </div>
      <div class="bg-teal-50/60 border border-teal-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-teal-700 block font-semibold">تأخیر کل مسیر (p99 Age)</span>
        <span id="promAgeP99" class="text-base font-black text-teal-800 ltr-num mt-0.5">0.0 ms</span>
      </div>
      <div class="bg-emerald-50/60 border border-emerald-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-emerald-700 block font-semibold">NATS PubAck (p99)</span>
        <span id="promPubAckP99" class="text-base font-black text-emerald-800 ltr-num mt-0.5">0.0 ms</span>
      </div>
      <div class="bg-amber-50/60 border border-amber-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-amber-700 block font-semibold">SQL Batch Ingest (p99)</span>
        <span id="promBatchP99" class="text-base font-black text-amber-800 ltr-num mt-0.5">0.0 ms</span>
      </div>
      <div class="bg-rose-50/60 border border-rose-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-rose-700 block font-semibold">Consumer Lag (NATS)</span>
        <span id="promConsumerLag" class="text-base font-black text-rose-800 ltr-num mt-0.5">0 msgs</span>
      </div>
      <div class="bg-slate-100 border border-slate-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-slate-600 block font-semibold">فاصله از آخرین تسویه</span>
        <span id="promSettlementAge" class="text-base font-black text-slate-800 ltr-num mt-0.5">0.0 s</span>
      </div>
    </div>
  </div>

  <!-- Gateway & gRPC Control Panel -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section delay-1">
    <div class="flex flex-col lg:flex-row justify-between items-start lg:items-center mb-5 gap-3 pb-4 border-b border-slate-100">
      <div class="flex items-start gap-3.5">
        <div class="w-11 h-11 rounded-2xl bg-indigo-50 border border-indigo-200/80 text-indigo-600 flex items-center justify-center shrink-0 mt-0.5">
          <i data-lucide="shield" class="w-5 h-5"></i>
        </div>
        <div>
          <div class="flex flex-wrap items-center gap-2">
            <h2 class="font-extrabold text-slate-900 text-base">درگاه ورودی و امنیت (REST API Gateway ──gRPC──▶ Publisher)</h2>
            <span id="gwReadyBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200 ltr-num">
              /readyz: Checking...
            </span>
            <span id="gwMtlsBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-sky-50 text-sky-700 border border-sky-200 ltr-num">
              mTLS: Configured
            </span>
            <span id="gwRateBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-purple-50 text-purple-700 border border-purple-200 ltr-num">
              Rate Limit: Active
            </span>
          </div>
          <p class="text-xs text-slate-500 mt-1">
            مانیتورینگ زنده درخواست‌های HTTP، محدودکننده نرخ توکن بر اساس X-API-Key، تلاش مجدد خودکار gRPC و ابزار Loadgen
          </p>
        </div>
      </div>

      <div class="flex flex-wrap gap-2">
        <button onclick="runGatewayLoadgen(200, 50, 'normal')" class="px-3.5 py-2 rounded-xl text-xs font-bold bg-indigo-600 text-white hover:bg-indigo-700 transition cursor-pointer shadow-sm">
          اجرای Loadgen (۲۰۰ واریز موازی)
        </button>
        <button onclick="runGatewayLoadgen(50, 50, 'same_key')" class="px-3.5 py-2 rounded-xl text-xs font-bold bg-amber-500 text-white hover:bg-amber-600 transition cursor-pointer shadow-sm">
          تست ۵۰ کلید تکراری هم‌زمان (Idempotency)
        </button>
        <button onclick="runGatewayLoadgen(350, 100, 'rate_limit_burst')" class="px-3.5 py-2 rounded-xl text-xs font-bold bg-rose-600 text-white hover:bg-rose-700 transition cursor-pointer shadow-sm">
          تست رگباری Rate Limit (429)
        </button>
      </div>
    </div>

    <!-- Gateway Counters -->
    <div class="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-8 gap-3 mb-2">
      <div class="bg-slate-50 border border-slate-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-slate-500 block font-semibold">کل درخواست‌ها</span>
        <span id="gwTotal" class="text-lg font-black text-slate-800 ltr-num">0</span>
      </div>
      <div class="bg-emerald-50/60 border border-emerald-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-emerald-700 block font-semibold">202 Accepted</span>
        <span id="gw202" class="text-lg font-black text-emerald-700 ltr-num">0</span>
      </div>
      <div class="bg-amber-50/60 border border-amber-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-amber-700 block font-semibold">تکراری خنثی‌شده</span>
        <span id="gwDup" class="text-lg font-black text-amber-700 ltr-num">0</span>
      </div>
      <div class="bg-purple-50/60 border border-purple-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-purple-700 block font-semibold">429 Rate Limited</span>
        <span id="gw429" class="text-lg font-black text-purple-700 ltr-num">0</span>
      </div>
      <div class="bg-sky-50/60 border border-sky-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-sky-700 block font-semibold">gRPC Auto-Retry</span>
        <span id="gwRetry" class="text-lg font-black text-sky-700 ltr-num">0</span>
      </div>
      <div class="bg-rose-50/60 border border-rose-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-rose-700 block font-semibold">401 Unauthorized</span>
        <span id="gw401" class="text-lg font-black text-rose-700 ltr-num">0</span>
      </div>
      <div class="bg-orange-50/60 border border-orange-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-orange-700 block font-semibold">400 / 413 Invalid</span>
        <span id="gw400" class="text-lg font-black text-orange-700 ltr-num">0</span>
      </div>
      <div class="bg-red-50/60 border border-red-200/80 p-3 rounded-2xl">
        <span class="text-[11px] text-red-700 block font-semibold">503 / 504 Timeout</span>
        <span id="gw5xx" class="text-lg font-black text-red-700 ltr-num">0</span>
      </div>
    </div>

    <div id="loadgenResultBanner" class="hidden bg-slate-900 text-white rounded-2xl p-3.5 text-xs font-mono ltr-num mt-3"></div>
  </div>

  <!-- Global Cluster Metric Cards -->
  <div class="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-4 gap-4 animate-section delay-1">
    
    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Publisher Replicas</span>
        <div class="w-9 h-9 rounded-xl bg-purple-50 border border-purple-100 text-purple-600 flex items-center justify-center">
          <i data-lucide="Layers" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-slate-800 ltr-num" id="pubReplicas">0</div>
      <div class="mt-1 text-[11px] text-purple-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-purple-500"></span> نودهای فعال انتشاردهنده (gRPC)
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Depositor Replicas</span>
        <div class="w-9 h-9 rounded-xl bg-sky-50 border border-sky-100 text-sky-600 flex items-center justify-center">
          <i data-lucide="server" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-slate-800 ltr-num" id="replicas">0</div>
      <div class="mt-1 text-[11px] text-sky-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-sky-500"></span> نودهای فعال مصرف‌کننده
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Total Workers</span>
        <div class="w-9 h-9 rounded-xl bg-indigo-50 border border-indigo-100 text-indigo-600 flex items-center justify-center">
          <i data-lucide="workflow" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-slate-800 ltr-num" id="workers">0</div>
      <div class="mt-1 text-[11px] text-indigo-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-indigo-500"></span> گوروتین‌های موازی Depositor
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Global Processed</span>
        <div class="w-9 h-9 rounded-xl bg-emerald-50 border border-emerald-100 text-emerald-600 flex items-center justify-center">
          <i data-lucide="check-circle-2" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-emerald-600 ltr-num" id="processed">0</div>
      <div class="mt-1 text-[11px] text-emerald-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-emerald-500"></span> کل پیام‌های ثبت‌شده (DB: <span id="dbTotal" class="ltr-num">0</span>)
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Settled (is_settled = TRUE)</span>
        <div class="w-9 h-9 rounded-xl bg-teal-50 border border-teal-100 text-teal-600 flex items-center justify-center">
          <i data-lucide="check-check" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-teal-600 ltr-num" id="dbSettled">0</div>
      <div class="mt-1 text-[11px] text-teal-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-teal-500"></span> تسویه‌شده در جدول balances
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Pending (is_settled = FALSE)</span>
        <div class="w-9 h-9 rounded-xl bg-amber-50 border border-amber-100 text-amber-600 flex items-center justify-center">
          <i data-lucide="clock" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-2xl font-black text-amber-600 ltr-num" id="dbPending">0</div>
      <div class="mt-1 text-[11px] text-amber-600 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-amber-500"></span> منتظر اجرای سیکل ۵ ثانیه‌ای PL/pgSQL
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Duplicates / DLQ</span>
        <div class="w-9 h-9 rounded-xl bg-rose-50 border border-rose-100 text-rose-600 flex items-center justify-center">
          <i data-lucide="shield-ban" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="flex items-baseline gap-2">
        <span class="text-2xl font-black text-amber-600 ltr-num" id="duplicates">0</span>
        <span class="text-slate-300">/</span>
        <span class="text-lg font-black text-rose-600 ltr-num" id="dlqCount">0</span>
      </div>
      <div class="mt-1 text-[11px] text-slate-500 font-medium flex items-center gap-1">
        <span class="w-1.5 h-1.5 rounded-full bg-rose-500"></span> تکراری خنثی‌شده / صف DLQ
      </div>
    </div>

    <div class="glass-card metric-card p-4 rounded-2xl bg-gradient-to-br from-white to-emerald-50/40">
      <div class="flex items-center justify-between mb-3">
        <span class="text-xs font-semibold text-slate-500">Ledger Audit</span>
        <div class="w-9 h-9 rounded-xl bg-emerald-100/80 border border-emerald-200 text-emerald-700 flex items-center justify-center">
          <i data-lucide="scale" class="w-4 h-4"></i>
        </div>
      </div>
      <div class="text-base font-extrabold text-slate-400 mt-1" id="reconBadge">Not checked yet</div>
      <div class="mt-1.5 text-[11px] text-slate-500 font-medium">تراز تراکنش‌های تسویه‌شده</div>
    </div>

  </div>

  <!-- Automated Ledger Reconciliation Panel -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section delay-2">
    <div class="flex flex-col lg:flex-row justify-between items-start lg:items-center mb-5 gap-3 pb-4 border-b border-slate-100">
      <div class="flex items-start gap-3.5">
        <div class="w-11 h-11 rounded-2xl bg-emerald-50 border border-emerald-200/80 text-emerald-600 flex items-center justify-center shrink-0 mt-0.5">
          <i data-lucide="file-check-2" class="w-5 h-5"></i>
        </div>
        <div>
          <h2 class="font-extrabold text-slate-900 text-base">موتور مغایرت‌گیری خودکار حسابداری (Automated Ledger Reconciliation)</h2>
          <p class="text-xs text-slate-500 mt-1">
            بررسی مستمر انطباق SUM(deposits.amount) برای رکوردهای تسویه‌شده (is_settled = TRUE) با جدول balances
          </p>
        </div>
      </div>
      <div id="reconStatusBox" class="px-4 py-2 rounded-2xl text-xs font-bold bg-emerald-50 border border-emerald-200 text-emerald-700 shadow-sm">
        انطباق ۱۰۰٪ دفتر کل و کیف‌پول‌ها (۰ مغایرت)
      </div>
    </div>

    <div class="grid grid-cols-1 md:grid-cols-3 gap-4">
      <div class="bg-gradient-to-l from-emerald-50/70 to-white border border-emerald-200/70 p-4 rounded-2xl flex justify-between items-center shadow-sm">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-xl bg-emerald-500 text-white flex items-center justify-center font-black text-sm shadow-sm shadow-emerald-500/20">USDT</div>
          <div>
            <span class="text-xs font-bold text-slate-700 block">تتر (Tether USD)</span>
            <span class="text-[11px] text-slate-400">مجموع تسویه‌شده در دفتر کل</span>
          </div>
        </div>
        <span id="ledgerUSDT" class="text-base font-extrabold text-emerald-700 ltr-num bg-white px-3 py-1.5 rounded-xl border border-emerald-100">0 USDT</span>
      </div>

      <div class="bg-gradient-to-l from-amber-50/70 to-white border border-amber-200/70 p-4 rounded-2xl flex justify-between items-center shadow-sm">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-xl bg-amber-500 text-white flex items-center justify-center font-black text-sm shadow-sm shadow-amber-500/20">BTC</div>
          <div>
            <span class="text-xs font-bold text-slate-700 block">بیت‌کوین (Bitcoin)</span>
            <span class="text-[11px] text-slate-400">مجموع تسویه‌شده در دفتر کل</span>
          </div>
        </div>
        <span id="ledgerBTC" class="text-base font-extrabold text-amber-700 ltr-num bg-white px-3 py-1.5 rounded-xl border border-amber-100">0 BTC</span>
      </div>

      <div class="bg-gradient-to-l from-sky-50/70 to-white border border-sky-200/70 p-4 rounded-2xl flex justify-between items-center shadow-sm">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-xl bg-sky-500 text-white flex items-center justify-center font-black text-xs shadow-sm shadow-sky-500/20">IRT</div>
          <div>
            <span class="text-xs font-bold text-slate-700 block">تومان ایران (IRT)</span>
            <span class="text-[11px] text-slate-400">مجموع تسویه‌شده در دفتر کل</span>
          </div>
        </div>
        <span id="ledgerIRT" class="text-base font-extrabold text-sky-700 ltr-num bg-white px-3 py-1.5 rounded-xl border border-sky-100">0 IRT</span>
      </div>
    </div>

    <div id="discrepancyContainer" class="hidden overflow-x-auto border border-rose-200 rounded-2xl mt-4 shadow-sm">
      <table class="w-full text-right text-xs">
        <thead class="text-rose-800 bg-rose-50 border-b border-rose-200 font-bold">
          <tr>
            <th class="py-3 px-4">کاربر</th>
            <th class="py-3 px-4">ارز</th>
            <th class="py-3 px-4">موجودی مورد انتظار</th>
            <th class="py-3 px-4">موجودی فعلی</th>
            <th class="py-3 px-4">میزان مغایرت</th>
          </tr>
        </thead>
        <tbody id="discrepancyRows" class="divide-y divide-rose-100 bg-white"></tbody>
      </table>
    </div>
  </div>

  <!-- Publisher & Depositor Live Replicas Grid -->
  <div class="grid grid-cols-1 lg:grid-cols-2 gap-6 animate-section delay-3">

    <!-- Active Publisher Replicas Table -->
    <div class="glass-card rounded-3xl p-5 md:p-6 flex flex-col">
      <div class="flex items-center justify-between mb-4">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-2xl bg-purple-50 border border-purple-200/80 text-purple-600 flex items-center justify-center shrink-0">
            <i data-lucide="server-cog" class="w-5 h-5"></i>
          </div>
          <div>
            <h2 class="font-extrabold text-slate-900 text-sm md:text-base">وضعیت نودهای Publisher (gRPC + Health :8090)</h2>
            <p class="text-xs text-slate-500 mt-0.5">کشف خودکار از طریق DNS سرویس (tasks.publisher)</p>
          </div>
        </div>
      </div>

      <div class="overflow-x-auto border border-slate-200/90 rounded-2xl bg-white flex-1">
        <table class="w-full text-right text-xs">
          <thead class="text-slate-600 bg-slate-50/90 border-b border-slate-200 font-bold">
            <tr>
              <th class="py-3 px-3.5">شناسه نمونه</th>
              <th class="py-3 px-3.5">وضعیت سلامت</th>
              <th class="py-3 px-3.5">پردازش‌شده (gRPC)</th>
              <th class="py-3 px-3.5">در حال اجرا</th>
              <th class="py-3 px-3.5">آپتایم</th>
            </tr>
          </thead>
          <tbody id="publisherRows" class="divide-y divide-slate-100"></tbody>
        </table>
      </div>
    </div>

    <!-- Active Depositor Replicas Table -->
    <div class="glass-card rounded-3xl p-5 md:p-6 flex flex-col">
      <div class="flex items-center justify-between mb-4">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-2xl bg-sky-50 border border-sky-200/80 text-sky-600 flex items-center justify-center shrink-0">
            <i data-lucide="radio" class="w-5 h-5"></i>
          </div>
          <div>
            <h2 class="font-extrabold text-slate-900 text-sm md:text-base">وضعیت نودهای Depositor (Worker Pool)</h2>
            <p class="text-xs text-slate-500 mt-0.5">دریافت تله‌متری زنده از طریق NATS</p>
          </div>
        </div>
      </div>

      <div class="overflow-x-auto border border-slate-200/90 rounded-2xl bg-white flex-1">
        <table class="w-full text-right text-xs">
          <thead class="text-slate-600 bg-slate-50/90 border-b border-slate-200 font-bold">
            <tr>
              <th class="py-3 px-3.5">شناسه نمونه</th>
              <th class="py-3 px-3.5">تعداد Worker</th>
              <th class="py-3 px-3.5">سرعت (TPS)</th>
              <th class="py-3 px-3.5">ثبت‌شده</th>
              <th class="py-3 px-3.5">تکراری / خطا</th>
            </tr>
          </thead>
          <tbody id="replicaRows" class="divide-y divide-slate-100"></tbody>
        </table>
      </div>
    </div>

  </div>

  <!-- DLQ Inspector & Replay Panel -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section delay-3">
    <div class="flex flex-col lg:flex-row justify-between items-start lg:items-center mb-5 gap-3">
      <div class="flex items-start gap-3.5">
        <div class="w-11 h-11 rounded-2xl bg-rose-50 border border-rose-200/80 text-rose-600 flex items-center justify-center shrink-0 mt-0.5">
          <i data-lucide="bug" class="w-5 h-5"></i>
        </div>
        <div>
          <h2 class="font-extrabold text-slate-900 text-base">بازرس صف پیام‌های مرده و بازپخش (DLQ Inspector + Replay)</h2>
          <p class="text-xs text-slate-500 mt-1">
            ثبت متادیتای کامل استریم مبدا با شناسه قطعی ضدتکرار
          </p>
        </div>
      </div>
    </div>

    <div class="overflow-x-auto border border-slate-200/90 rounded-2xl bg-white shadow-inner">
      <table class="w-full text-right text-xs">
        <thead class="text-slate-600 bg-slate-50/90 border-b border-slate-200 font-bold">
          <tr>
            <th class="py-3.5 px-4">DLQ Seq</th>
            <th class="py-3.5 px-4">متادیتای مبدا</th>
            <th class="py-3.5 px-4">شناسه رویداد</th>
            <th class="py-3.5 px-4">علت خطا</th>
            <th class="py-3.5 px-4">Payload اصلی</th>
            <th class="py-3.5 px-4 text-left">عملیات بازپخش</th>
          </tr>
        </thead>
        <tbody id="dlqRows" class="divide-y divide-slate-100"></tbody>
      </table>
    </div>
  </div>

  <!-- Charts (TPS + Prometheus Latency Quantiles) & Recent Activity Grid -->
  <div class="grid grid-cols-1 lg:grid-cols-12 gap-6 animate-section delay-4">
    
    <div class="lg:col-span-4 glass-card rounded-3xl p-5 md:p-6 flex flex-col">
      <div class="flex items-center justify-between mb-4">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-2xl bg-indigo-50 border border-indigo-100 text-indigo-600 flex items-center justify-center">
            <i data-lucide="activity" class="w-5 h-5"></i>
          </div>
          <div>
            <h2 class="font-extrabold text-slate-900 text-sm md:text-base">نمودار زنده سرعت خوشه (TPS)</h2>
            <p class="text-xs text-slate-500">نرخ تراکنش‌های ثبت‌شده در ثانیه</p>
          </div>
        </div>
      </div>
      <div class="relative flex-1 w-full min-h-[260px] bg-slate-50/50 rounded-2xl p-3 border border-slate-100">
        <canvas id="clusterChart"></canvas>
      </div>
    </div>

    <div class="lg:col-span-4 glass-card rounded-3xl p-5 md:p-6 flex flex-col">
      <div class="flex items-center justify-between mb-4">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-2xl bg-orange-50 border border-orange-100 text-orange-600 flex items-center justify-center">
            <i data-lucide="timer" class="w-5 h-5"></i>
          </div>
          <div>
            <h2 class="font-extrabold text-slate-900 text-sm md:text-base">نمودار صدک‌های تأخیر پرومتئوس (ms)</h2>
            <p class="text-xs text-slate-500">Gateway p99 و End-to-End Event Age p99</p>
          </div>
        </div>
      </div>
      <div class="relative flex-1 w-full min-h-[260px] bg-slate-50/50 rounded-2xl p-3 border border-slate-100">
        <canvas id="latencyChart"></canvas>
      </div>
    </div>

    <div class="lg:col-span-4 glass-card rounded-3xl p-5 md:p-6 flex flex-col">
      <div class="flex items-center justify-between mb-4">
        <div class="flex items-center gap-3">
          <div class="w-10 h-10 rounded-2xl bg-emerald-50 border border-emerald-100 text-emerald-600 flex items-center justify-center">
            <i data-lucide="arrow-down-left" class="w-5 h-5"></i>
          </div>
          <div>
            <h2 class="font-extrabold text-slate-900 text-sm md:text-base">آخرین تراکنش‌های ثبت‌شده</h2>
            <p class="text-xs text-slate-500">۱۵ واریز آخر در دیتابیس</p>
          </div>
        </div>
      </div>
      <div class="overflow-y-auto max-h-[275px] border border-slate-200/90 rounded-2xl flex-1 bg-white">
        <table class="w-full text-right text-xs">
          <thead class="text-slate-600 bg-slate-50/95 sticky top-0 border-b border-slate-200 font-bold z-10 backdrop-blur-sm">
            <tr>
              <th class="py-3 px-3">شناسه پیام</th>
              <th class="py-3 px-3">کاربر</th>
              <th class="py-3 px-3">مبلغ</th>
              <th class="py-3 px-3">تسویه</th>
              <th class="py-3 px-3">زمان</th>
            </tr>
          </thead>
          <tbody id="recentDepositsRows" class="divide-y divide-slate-100"></tbody>
        </table>
      </div>
    </div>

  </div>

  <!-- PostgreSQL Balances Table -->
  <div class="glass-card rounded-3xl p-5 md:p-6 animate-section delay-5">
    <div class="flex flex-col sm:flex-row justify-between items-start sm:items-center mb-5 gap-3">
      <div class="flex items-center gap-3.5">
        <div class="w-11 h-11 rounded-2xl bg-teal-50 border border-teal-200/80 text-teal-600 flex items-center justify-center shrink-0">
          <i data-lucide="wallet" class="w-5 h-5"></i>
        </div>
        <div>
          <h2 class="font-extrabold text-slate-900 text-base">موجودی لحظه‌ای کیف‌پول کاربران در PostgreSQL (جدول balances)</h2>
          <p class="text-xs text-slate-500 mt-0.5">به‌روزرسانی دسته‌ای دوره‌ای (هر ۵ ثانیه یک‌بار برای هر کاربر) توسط تابع PL/pgSQL</p>
        </div>
      </div>
    </div>

    <div class="overflow-x-auto border border-slate-200/90 rounded-2xl bg-white">
      <table class="w-full text-right text-sm">
        <thead class="text-xs text-slate-600 border-b border-slate-200 bg-slate-50/90 font-bold">
          <tr>
            <th class="py-3.5 px-4">شناسه کاربر</th>
            <th class="py-3.5 px-4">موجودی تتر (USDT)</th>
            <th class="py-3.5 px-4">موجودی بیت‌کوین (BTC)</th>
            <th class="py-3.5 px-4">موجودی تومان (IRT)</th>
            <th class="py-3.5 px-4">آخرین به‌روزرسانی</th>
          </tr>
        </thead>
        <tbody id="balancesRows" class="divide-y divide-slate-100"></tbody>
      </table>
    </div>
  </div>

</div>

<!-- Replay Modal -->
<div id="replayModal" class="fixed inset-0 bg-slate-900/40 backdrop-blur-sm hidden items-center justify-center p-4 z-50 transition-opacity">
  <div class="bg-white border border-slate-200 rounded-3xl max-w-xl w-full p-6 space-y-5 shadow-2xl animate-section">
    <div class="flex justify-between items-center border-b border-slate-100 pb-4">
      <div class="flex items-center gap-3">
        <div class="w-10 h-10 rounded-2xl bg-sky-50 border border-sky-200 text-sky-600 flex items-center justify-center">
          <i data-lucide="rotate-ccw" class="w-5 h-5"></i>
        </div>
        <div>
          <h3 class="text-base font-extrabold text-slate-900">اصلاح و بازپخش پیام DLQ</h3>
        </div>
      </div>
      <button onclick="closeReplayModal()" class="w-8 h-8 rounded-xl bg-slate-100 text-slate-500 hover:bg-rose-50 hover:text-rose-600 flex items-center justify-center text-lg font-bold transition cursor-pointer">×</button>
    </div>

    <input type="hidden" id="replaySeq" value="0" />
    <div>
      <label class="block text-xs font-bold text-slate-700 mb-2">محتوای پیام (JSON Payload):</label>
      <textarea id="replayPayload" rows="5" class="w-full bg-slate-900 border border-slate-800 rounded-2xl p-4 text-xs text-emerald-300 ltr-num focus:outline-none focus:ring-2 focus:ring-sky-500 shadow-inner leading-relaxed"></textarea>
    </div>

    <div class="flex justify-end gap-3 pt-2">
      <button onclick="closeReplayModal()" class="px-5 py-2.5 rounded-xl text-xs font-bold bg-slate-100 text-slate-700 hover:bg-slate-200 transition cursor-pointer">انصراف</button>
      <button onclick="submitReplay()" class="px-5 py-2.5 rounded-xl text-xs font-bold bg-gradient-to-r from-emerald-600 to-teal-600 text-white hover:from-emerald-500 hover:to-teal-500 shadow-md shadow-emerald-600/20 transition cursor-pointer">
        ارسال به استریم اصلی و حذف از DLQ
      </button>
    </div>
  </div>
</div>

<div id="loginModal" class="fixed inset-0 bg-slate-900/40 backdrop-blur-sm hidden items-center justify-center p-4 z-50 transition-opacity">
  <div class="bg-white border border-slate-200 rounded-3xl max-w-md w-full p-6 space-y-5 shadow-2xl animate-section">
    <div class="flex justify-between items-center border-b border-slate-100 pb-4">
      <div class="flex items-center gap-3">
        <div class="w-10 h-10 rounded-2xl bg-amber-50 border border-amber-200 text-amber-600 flex items-center justify-center">
          <i data-lucide="lock" class="w-5 h-5"></i>
        </div>
        <div>
          <h3 class="text-base font-extrabold text-slate-900">ورود مدیر داشبورد</h3>
          <p class="text-[11px] text-slate-500 mt-0.5">برای عملیات تغییر دهنده، توکن مدیر (DASHBOARD_ADMIN_TOKEN) لازم است.</p>
        </div>
      </div>
      <button onclick="closeLoginModal(false)" class="w-8 h-8 rounded-xl bg-slate-100 text-slate-500 hover:bg-rose-50 hover:text-rose-600 flex items-center justify-center text-lg font-bold transition cursor-pointer">×</button>
    </div>
    <div>
      <label for="adminTokenInput" class="block text-xs font-bold text-slate-700 mb-2">توکن مدیر:</label>
      <input id="adminTokenInput" type="password" autocomplete="current-password" class="w-full bg-slate-50 border border-slate-200 rounded-2xl p-3 text-xs ltr-num focus:outline-none focus:ring-2 focus:ring-amber-500" onkeydown="if (event.key === 'Enter') { submitLogin(); }" />
      <p id="loginError" class="text-[11px] text-rose-600 font-semibold mt-2"></p>
    </div>
    <div class="flex justify-end gap-3 pt-2">
      <button onclick="closeLoginModal(false)" class="px-5 py-2.5 rounded-xl text-xs font-bold bg-slate-100 text-slate-700 hover:bg-slate-200 transition cursor-pointer">انصراف</button>
      <button onclick="submitLogin()" class="px-5 py-2.5 rounded-xl text-xs font-bold bg-amber-600 text-white hover:bg-amber-700 shadow-md transition cursor-pointer">ورود</button>
    </div>
  </div>
</div>

<script>
lucide.createIcons();

// Everyone waiting for a login (stats polling, buttons) shares one modal and one outcome.
let loginWaiters = [];

function requestAdminLogin() {
  return new Promise(function(resolve) {
    loginWaiters.push(resolve);
    if (loginWaiters.length > 1) {
      return;
    }
    document.getElementById('adminTokenInput').value = '';
    document.getElementById('loginError').innerText = '';
    const modal = document.getElementById('loginModal');
    modal.classList.remove('hidden');
    modal.classList.add('flex');
    document.getElementById('adminTokenInput').focus();
  });
}

function closeLoginModal(success) {
  const modal = document.getElementById('loginModal');
  modal.classList.add('hidden');
  modal.classList.remove('flex');
  document.getElementById('adminTokenInput').value = '';
  const waiters = loginWaiters;
  loginWaiters = [];
  waiters.forEach(function(resolve) { resolve(Boolean(success)); });
}

async function submitLogin() {
  const token = document.getElementById('adminTokenInput').value;
  const errorBox = document.getElementById('loginError');
  try {
    const res = await fetch('/api/login', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ token: token })
    });
    if (res.ok) {
      showToast('ورود مدیر انجام شد', 'info');
      closeLoginModal(true);
      return;
    }
    errorBox.innerText = res.status === 503 ? 'ورود مدیر در این استقرار غیرفعال است' : 'توکن مدیر نامعتبر است';
  } catch (e) {
    errorBox.innerText = 'خطا در ارتباط با سرور';
  }
}

// adminFetch sends a mutating request; on 401 it asks for the admin token once and retries.
async function adminFetch(url, options) {
  const opts = Object.assign({ credentials: 'same-origin' }, options || {});
  const res = await fetch(url, opts);
  if (res.status !== 401) {
    return res;
  }
  const loggedIn = await requestAdminLogin();
  if (!loggedIn) {
    return res;
  }
  return fetch(url, opts);
}

let lastGlobalProc = null;
let lastTick = Date.now();
let dlqCache = {};

function setText(id, val) {
    const el = document.getElementById(id);
    if (el) el.innerText = val;
}

function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    const amp = String.fromCharCode(38);
    return String(str)
        .replaceAll(amp, amp + 'amp;')
        .replaceAll('<', amp + 'lt;')
        .replaceAll('>', amp + 'gt;')
        .replaceAll('"', amp + 'quot;')
        .replaceAll("'", amp + '#39;');
}

const ctx = document.getElementById('clusterChart').getContext('2d');
const chartGradient = ctx.createLinearGradient(0, 0, 0, 240);
chartGradient.addColorStop(0, 'rgba(79, 70, 229, 0.24)');
chartGradient.addColorStop(1, 'rgba(56, 189, 248, 0.01)');

const chartData = {
    labels: [],
    datasets: [{
        label: 'Global TPS',
        data: [],
        borderColor: '#4f46e5',
        borderWidth: 2.5,
        backgroundColor: chartGradient,
        pointBackgroundColor: '#ffffff',
        pointBorderColor: '#4f46e5',
        pointBorderWidth: 2,
        pointRadius: 3,
        pointHoverRadius: 5,
        fill: true,
        tension: 0.38
    }]
};

const clusterChart = new Chart(ctx, {
    type: 'line',
    data: chartData,
    options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        scales: {
            x: {
                ticks: { color: '#64748b', font: { family: 'Vazirmatn', size: 10 } },
                grid: { color: '#e2e8f0', borderDash: [4, 4] }
            },
            y: {
                beginAtZero: true,
                ticks: { color: '#64748b', font: { family: 'JetBrains Mono', size: 10 } },
                grid: { color: '#e2e8f0', borderDash: [4, 4] }
            }
        },
        plugins: {
            legend: { display: false }
        }
    }
});

const latCtx = document.getElementById('latencyChart').getContext('2d');
const latencyChartData = {
    labels: [],
    datasets: [
        {
            label: 'Gateway HTTP p99 (ms)',
            data: [],
            borderColor: '#ea580c',
            borderWidth: 2,
            pointRadius: 2,
            fill: false,
            tension: 0.35
        },
        {
            label: 'E2E Event Age p99 (ms)',
            data: [],
            borderColor: '#0d9488',
            borderWidth: 2,
            pointRadius: 2,
            fill: false,
            tension: 0.35
        }
    ]
};

const latencyChart = new Chart(latCtx, {
    type: 'line',
    data: latencyChartData,
    options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        scales: {
            x: {
                ticks: { color: '#64748b', font: { family: 'Vazirmatn', size: 10 } },
                grid: { color: '#e2e8f0', borderDash: [4, 4] }
            },
            y: {
                beginAtZero: true,
                ticks: { color: '#64748b', font: { family: 'JetBrains Mono', size: 10 } },
                grid: { color: '#e2e8f0', borderDash: [4, 4] }
            }
        },
        plugins: {
            legend: {
                display: true,
                labels: { font: { family: 'JetBrains Mono', size: 10 }, boxWidth: 10 }
            }
        }
    }
});

function showToast(message, type) {
    const container = document.getElementById('toastContainer');
    const toast = document.createElement('div');
    const colorClasses = type === 'warn'
        ? 'bg-amber-600 text-white shadow-amber-600/20'
        : 'bg-slate-900 text-white shadow-slate-900/20';
    toast.className = 'px-4 py-3 rounded-2xl text-xs font-bold shadow-xl flex items-center gap-2.5 transition-all duration-300 ' + colorClasses;
    toast.innerText = message;
    container.appendChild(toast);
    setTimeout(function() {
        toast.style.opacity = '0';
        toast.style.transform = 'translateY(8px)';
        setTimeout(function() { toast.remove(); }, 300);
    }, 2600);
}

function formatDec(str) {
    if (str === null || str === undefined) return '0';
    let s = String(str).trim();
    if (s === '' || s === '0') return '0';
    let sign = '';
    if (s.startsWith('-')) {
        sign = '-';
        s = s.slice(1);
    }
    const parts = s.split('.');
    const intPart = parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    if (parts.length > 1) {
        const frac = parts[1].replace(/0+$/, '');
        if (frac.length > 0) {
            return sign + intPart + '.' + frac;
        }
    }
    return sign + intPart;
}

function getCurrencyBadge(cur, amount) {
    const safeCur = escapeHtml(cur);
    const safeAmt = escapeHtml(formatDec(amount));
    if (cur === 'USDT') {
        return '<span class="inline-flex items-center gap-1 px-2.5 py-1 rounded-lg bg-emerald-50 text-emerald-700 border border-emerald-200/70 ltr-num font-bold">' + safeAmt + ' USDT</span>';
    }
    if (cur === 'BTC') {
        return '<span class="inline-flex items-center gap-1 px-2.5 py-1 rounded-lg bg-amber-50 text-amber-700 border border-amber-200/70 ltr-num font-bold">' + safeAmt + ' BTC</span>';
    }
    return '<span class="inline-flex items-center gap-1 px-2.5 py-1 rounded-lg bg-sky-50 text-sky-700 border border-sky-200/70 ltr-num font-bold">' + safeAmt + ' ' + safeCur + '</span>';
}

function getSettlementBadge(settled) {
    if (settled) {
        return '<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200">تسویه‌شده</span>';
    }
    return '<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-bold bg-amber-50 text-amber-700 border border-amber-200 animate-pulse">در انتظار</span>';
}

function getPubStatusBadge(pub) {
    if (pub.ready && !pub.draining) {
        return '<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200 ltr-num">SERVING</span>';
    }
    if (pub.draining) {
        return '<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-bold bg-amber-50 text-amber-700 border border-amber-200 ltr-num animate-pulse">DRAINING</span>';
    }
    return '<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-bold bg-rose-50 text-rose-700 border border-rose-200 ltr-num">' + escapeHtml(pub.status) + '</span>';
}

async function refresh() {
  if (loginWaiters.length > 0) {
    return; // paused until the admin logs in
  }
  try {
    const res = await fetch('/api/stats', { credentials: 'same-origin' });
    if (res.status === 401) {
      // Ledger data requires a login; ask once and let the next poll load the data.
      if (loginWaiters.length === 0) {
        requestAdminLogin();
      }
      return;
    }
    const d = await res.json();
    
    setText('pubReplicas', d.publisher_replicas || 0);
    setText('replicas', d.active_replicas || 0);
    setText('workers', d.total_workers || 0);
    setText('tps', (d.global_tps || 0).toFixed(1) + ' TPS');
    setText('processed', (d.global_processed || 0).toLocaleString());
    setText('duplicates', (d.global_duplicates || 0).toLocaleString());
    setText('dlqCount', (d.dlq_total_count || 0).toLocaleString());
    setText('dbTotal', (d.db_total_deposits || 0).toLocaleString());
    setText('dbSettled', (d.db_settled_deposits || 0).toLocaleString());
    setText('dbPending', (d.db_pending_deposits || 0).toLocaleString());

    if (d.prometheus) {
        const promBadge = document.getElementById('promOnlineBadge');
        if (d.prometheus.online) {
            promBadge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200 ltr-num';
            promBadge.innerText = 'Targets UP: ' + d.prometheus.targets_up + '/' + d.prometheus.targets_total;
        } else {
            promBadge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-amber-50 text-amber-700 border border-amber-200 ltr-num';
            promBadge.innerText = 'Prometheus: Offline';
        }
        setText('promSeriesBadge', 'TSDB Series: ' + Number(d.prometheus.tsdb_head_series || 0).toLocaleString());
        setText('promGwP50P95', Number(d.prometheus.gateway_p50_ms || 0).toFixed(1) + ' / ' + Number(d.prometheus.gateway_p95_ms || 0).toFixed(1) + ' ms');
        setText('promGwP99', Number(d.prometheus.gateway_p99_ms || 0).toFixed(2) + ' ms');
        setText('promAgeP50P95', Number(d.prometheus.event_age_p50_ms || 0).toFixed(1) + ' / ' + Number(d.prometheus.event_age_p95_ms || 0).toFixed(1) + ' ms');
        setText('promAgeP99', Number(d.prometheus.event_age_p99_ms || 0).toFixed(1) + ' ms');
        setText('promPubAckP99', Number(d.prometheus.pub_ack_p99_ms || 0).toFixed(2) + ' ms');
        setText('promBatchP99', Number(d.prometheus.batch_ingest_p99_ms || 0).toFixed(2) + ' ms');
        setText('promConsumerLag', Number(d.prometheus.depositor_consumer_lag || 0).toLocaleString() + ' msgs');
        setText('promSettlementAge', Number(d.prometheus.last_settlement_age_sec || 0).toFixed(1) + ' s');
    }

    if (d.gateway) {
        setText('gwTotal', d.gateway.total_requests.toLocaleString());
        setText('gw202', d.gateway.accepted_202.toLocaleString());
        setText('gwDup', d.gateway.duplicates.toLocaleString());
        setText('gw429', d.gateway.rate_limited_429.toLocaleString());
        setText('gwRetry', d.gateway.grpc_retries.toLocaleString());
        setText('gw401', d.gateway.unauthorized_401.toLocaleString());
        setText('gw400', (d.gateway.bad_request_400 + d.gateway.payload_large_413).toLocaleString());
        setText('gw5xx', d.gateway.upstream_error_5xx.toLocaleString());

        const readyBadge = document.getElementById('gwReadyBadge');
        if (d.gateway.online && d.gateway.ready) {
            readyBadge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200 ltr-num';
            readyBadge.innerText = '/readyz: 200 OK';
        } else {
            readyBadge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-rose-50 text-rose-700 border border-rose-200 ltr-num animate-pulse';
            readyBadge.innerText = '/readyz: 503 Unavailable';
        }

        setText('gwMtlsBadge', d.gateway.mtls_enabled ? 'mTLS: Active' : 'mTLS: Inactive (Env Off)');
        setText('gwRateBadge', 'Rate Limit: ' + d.gateway.rate_limit_rps + ' RPS (Burst ' + d.gateway.rate_limit_burst + ')');
    }

    if (d.reconciliation) {
        setText('ledgerUSDT', formatDec(d.reconciliation.total_ledger_usdt) + ' USDT');
        setText('ledgerBTC', formatDec(d.reconciliation.total_ledger_btc) + ' BTC');
        setText('ledgerIRT', formatDec(d.reconciliation.total_ledger_irt) + ' IRT');

        const badge = document.getElementById('reconBadge');
        const statusBox = document.getElementById('reconStatusBox');
        const discContainer = document.getElementById('discrepancyContainer');
        const discRows = document.getElementById('discrepancyRows');

        if (d.reconciliation.is_balanced) {
            badge.className = 'text-base font-extrabold text-emerald-600 mt-1';
            badge.innerText = 'Verified OK';
            statusBox.className = 'px-4 py-2 rounded-2xl text-xs font-bold bg-emerald-50 border border-emerald-200 text-emerald-700 shadow-sm';
            statusBox.innerText = 'انطباق ۱۰۰٪ تراکنش‌های تسویه‌شده و کیف‌پول‌ها (در صف تسویه: ' + (d.db_pending_deposits || 0).toLocaleString() + ' | بررسی: ' + d.reconciliation.checked_at + ')';
            discContainer.classList.add('hidden');
        } else if (d.reconciliation.status === 'pending' || d.reconciliation.status === 'stale') {
            badge.className = 'text-base font-extrabold text-amber-600 mt-1';
            badge.innerText = d.reconciliation.status === 'pending' ? 'Not checked yet' : 'Check is stale';
            statusBox.className = 'px-4 py-2 rounded-2xl text-xs font-bold bg-amber-50 border border-amber-200 text-amber-700 shadow-sm';
            statusBox.innerText = d.reconciliation.status === 'pending'
                ? 'هنوز تطبیق مستقل دفتر کل اجرا نشده است'
                : 'آخرین تطبیق مستقل دفتر کل قدیمی است (بررسی: ' + d.reconciliation.checked_at + ')';
            discContainer.classList.add('hidden');
        } else {
            badge.className = 'text-base font-extrabold text-rose-600 mt-1 animate-pulse';
            badge.innerText = 'Discrepancy (' + d.reconciliation.discrepancy_count + ')';
            statusBox.className = 'px-4 py-2 rounded-2xl text-xs font-bold bg-rose-50 border border-rose-200 text-rose-700 shadow-sm';
            statusBox.innerText = 'هشدار مغایرت حسابداری! تعداد: ' + d.reconciliation.discrepancy_count;
            discContainer.classList.remove('hidden');
            discRows.innerHTML = d.reconciliation.discrepancies.map(function(item) {
                return '<tr class="hover:bg-rose-50/40 transition">' +
                '<td class="py-2.5 px-4 font-bold text-slate-800">کاربر #' + Number(item.user_id) + '</td>' +
                '<td class="py-2.5 px-4 font-bold text-amber-700">' + escapeHtml(item.currency) + '</td>' +
                '<td class="py-2.5 px-4 ltr-num text-emerald-700 font-semibold">' + escapeHtml(formatDec(item.expected_balance)) + '</td>' +
                '<td class="py-2.5 px-4 ltr-num text-rose-700 font-semibold">' + escapeHtml(formatDec(item.actual_balance)) + '</td>' +
                '<td class="py-2.5 px-4 ltr-num font-extrabold text-rose-600">' + escapeHtml(formatDec(item.difference)) + '</td>' +
                '</tr>';
            }).join('');
        }
    }

    const pubTbody = document.getElementById('publisherRows');
    if (!d.publishers || d.publishers.length === 0) {
        pubTbody.innerHTML = '<tr><td colspan="5" class="py-8 text-center text-slate-400 font-medium">هیچ نمونه Publisher یافت نشد...</td></tr>';
    } else {
        pubTbody.innerHTML = d.publishers.map(function(p) {
            return '<tr class="hover:bg-slate-50/90 transition">' +
            '<td class="py-3 px-3.5 font-mono text-purple-800 font-bold ltr-num">' + escapeHtml(p.instance_id) + '</td>' +
            '<td class="py-3 px-3.5">' + getPubStatusBadge(p) + '</td>' +
            '<td class="py-3 px-3.5 text-slate-900 font-bold ltr-num">' + Number(p.processed_requests || 0).toLocaleString() + '</td>' +
            '<td class="py-3 px-3.5 text-indigo-600 font-bold ltr-num">' + Number(p.in_flight_requests || 0) + '</td>' +
            '<td class="py-3 px-3.5 text-slate-500 font-medium ltr-num">' + Number(p.uptime_seconds || 0).toFixed(0) + 's</td>' +
            '</tr>';
        }).join('');
    }

    const dlqTbody = document.getElementById('dlqRows');
    if (!d.dlq_messages || d.dlq_messages.length === 0) {
        dlqTbody.innerHTML = '<tr><td colspan="6" class="py-8 text-center text-slate-400 font-medium">صف DLQ خالی است.</td></tr>';
    } else {
        dlqCache = {};
        dlqTbody.innerHTML = d.dlq_messages.map(function(m) {
            const seq = Number(m.dlq_sequence);
            dlqCache[seq] = m.original_event;
            const srcMeta = escapeHtml(m.source_stream || 'DEPOSITS') + ' #' + Number(m.stream_sequence);
            return '<tr class="hover:bg-slate-50/90 transition">' +
                '<td class="py-3 px-4 ltr-num font-extrabold text-rose-600"><span class="bg-rose-50 border border-rose-200 px-2 py-0.5 rounded-lg">#' + seq + '</span></td>' +
                '<td class="py-3 px-4 ltr-num text-sky-700 text-[11px] font-semibold">' + srcMeta + '</td>' +
                '<td class="py-3 px-4 ltr-num text-indigo-700 font-semibold">' + escapeHtml(m.event_id || 'N/A') + '</td>' +
                '<td class="py-3 px-4"><span class="px-2.5 py-1 rounded-lg bg-amber-50 border border-amber-200/70 text-amber-800 font-semibold">' + escapeHtml(m.reason) + '</span></td>' +
                '<td class="py-3 px-4 ltr-num text-slate-600 max-w-xs truncate font-mono bg-slate-50/70 rounded">' + escapeHtml(m.original_event) + '</td>' +
                '<td class="py-3 px-4 text-left">' +
                '<button onclick="openReplayModal(' + seq + ')" class="px-3.5 py-1.5 rounded-xl bg-sky-600 hover:bg-sky-700 text-white font-bold text-[11px] shadow-sm transition cursor-pointer">اصلاح و بازپخش</button>' +
                '</td>' +
                '</tr>';
        }).join('');
    }

    const btn = document.getElementById('pubBtn');
    if (!d.simulation_allowed) {
        btn.className = 'px-4 py-2.5 rounded-2xl text-xs font-bold shadow-sm flex items-center gap-2 bg-slate-200 text-slate-500 cursor-not-allowed';
        btn.innerHTML = '<span class="w-2 h-2 rounded-full bg-slate-400"></span><span>Publisher: Disabled</span>';
    } else if (d.publish_enabled) {
        btn.className = 'px-4 py-2.5 rounded-2xl text-xs font-bold transition-all duration-200 shadow-sm flex items-center gap-2 cursor-pointer bg-emerald-600 text-white hover:bg-emerald-700 active:scale-95';
        btn.innerHTML = '<span class="w-2 h-2 rounded-full bg-white animate-ping"></span><span>Publisher: Running</span>';
    } else {
        btn.className = 'px-4 py-2.5 rounded-2xl text-xs font-bold transition-all duration-200 shadow-sm flex items-center gap-2 cursor-pointer bg-rose-600 text-white hover:bg-rose-700 active:scale-95';
        btn.innerHTML = '<span class="w-2 h-2 rounded-full bg-rose-200"></span><span>Publisher: Paused</span>';
    }

    const tbody = document.getElementById('replicaRows');
    if (!d.replicas || d.replicas.length === 0) {
        tbody.innerHTML = '<tr><td colspan="5" class="py-8 text-center text-slate-400 font-medium">هیچ نمونه Depositor متصل نیست...</td></tr>';
    } else {
        tbody.innerHTML = d.replicas.map(function(r) { 
          return '<tr class="hover:bg-slate-50/90 transition">' +
          '<td class="py-3 px-3.5 font-mono text-sky-800 font-bold ltr-num">' + escapeHtml(r.instance_id) + '</td>' +
          '<td class="py-3 px-3.5 text-slate-700 font-bold ltr-num">' + Number(r.worker_count) + ' Workers</td>' +
          '<td class="py-3 px-3.5 text-emerald-600 font-extrabold ltr-num">' + Number(r.current_tps).toFixed(1) + ' /s</td>' +
          '<td class="py-3 px-3.5 text-slate-900 font-bold ltr-num">' + Number(r.processed_total).toLocaleString() + '</td>' +
          '<td class="py-3 px-3.5 ltr-num"><span class="text-amber-600 font-bold">' + Number(r.duplicates_total).toLocaleString() + '</span> / <span class="text-rose-600 font-bold">' + Number(r.failed_total).toLocaleString() + '</span></td>' +
          '</tr>';
        }).join('');
    }

    const recTbody = document.getElementById('recentDepositsRows');
    if (!d.recent_deposits || d.recent_deposits.length === 0) {
        recTbody.innerHTML = '<tr><td colspan="5" class="py-8 text-center text-slate-400 font-medium">هنوز تراکنشی ثبت نشده...</td></tr>';
    } else {
        recTbody.innerHTML = d.recent_deposits.map(function(item) { 
            const shortID = escapeHtml((item.event_id || '').substring(0, 12));
            return '<tr class="hover:bg-slate-50/90 transition">' +
            '<td class="py-2.5 px-3 font-mono text-indigo-600 font-semibold ltr-num">' + shortID + '...</td>' +
            '<td class="py-2.5 px-3 text-slate-700 font-bold">#' + Number(item.user_id) + '</td>' +
            '<td class="py-2.5 px-3">' + getCurrencyBadge(item.currency, item.amount) + '</td>' +
            '<td class="py-2.5 px-3">' + getSettlementBadge(item.is_settled) + '</td>' +
            '<td class="py-2.5 px-3 text-slate-400 ltr-num text-[11px] font-medium">' + escapeHtml(item.processed_at) + '</td>' +
            '</tr>';
        }).join('');
    }

    const balTbody = document.getElementById('balancesRows');
    if (!d.balances || d.balances.length === 0) {
        balTbody.innerHTML = '<tr><td colspan="5" class="py-8 text-center text-slate-400 font-medium">کیف‌پولی یافت نشد...</td></tr>';
    } else {
        balTbody.innerHTML = d.balances.map(function(b) { 
            return '<tr class="hover:bg-slate-50/90 transition">' +
            '<td class="py-3.5 px-4 font-extrabold text-slate-800">کاربر #' + Number(b.user_id) + '</td>' +
            '<td class="py-3.5 px-4"><span class="text-emerald-700 font-bold text-xs ltr-num">' + escapeHtml(formatDec(b.usdt)) + ' USDT</span></td>' +
            '<td class="py-3.5 px-4"><span class="text-amber-700 font-bold text-xs ltr-num">' + escapeHtml(formatDec(b.btc)) + ' BTC</span></td>' +
            '<td class="py-3.5 px-4"><span class="text-sky-700 font-bold text-xs ltr-num">' + escapeHtml(formatDec(b.irt)) + ' IRT</span></td>' +
            '<td class="py-3.5 px-4 text-slate-400 text-xs ltr-num font-medium">' + escapeHtml(b.updated_at) + '</td>' +
            '</tr>';
        }).join('');
    }

    const now = Date.now();
    const dt = (now - lastTick) / 1000;
    if (lastGlobalProc !== null && dt >= 0.9) {
        let displayTPS = d.global_tps || 0;
        if (displayTPS === 0 && d.global_processed > lastGlobalProc) {
            displayTPS = (d.global_processed - lastGlobalProc) / dt;
            setText('tps', displayTPS.toFixed(1) + ' TPS');
        }
        lastGlobalProc = d.global_processed;

        const timeLabel = new Date().toLocaleTimeString('fa-IR');
        chartData.labels.push(timeLabel);
        chartData.datasets[0].data.push(displayTPS);

        if (chartData.labels.length > 25) {
            chartData.labels.shift();
            chartData.datasets[0].data.shift();
        }
        clusterChart.update();

        if (d.prometheus) {
            latencyChartData.labels.push(timeLabel);
            latencyChartData.datasets[0].data.push(Number(d.prometheus.gateway_p99_ms || 0));
            latencyChartData.datasets[1].data.push(Number(d.prometheus.event_age_p99_ms || 0));
            if (latencyChartData.labels.length > 25) {
                latencyChartData.labels.shift();
                latencyChartData.datasets[0].data.shift();
                latencyChartData.datasets[1].data.shift();
            }
            latencyChart.update();
        }

        lastTick = now;
    } else if (lastGlobalProc === null) {
        lastTick = now;
        lastGlobalProc = d.global_processed || 0;
    }

  } catch (e) {}
}

async function triggerSettlementNow() {
  try {
    const res = await adminFetch('/api/settlement/trigger', { method: 'POST' });
    const data = await res.json();
    if (res.ok && data.settled) {
      showToast('تسویه دسته‌ای انجام شد (' + Number(data.settled_count).toLocaleString() + ' تراکنش)', 'info');
      refresh();
    } else if (res.status === 409) {
      showToast('یک تسویه هم‌اکنون در حال اجراست؛ کمی بعد دوباره تلاش کنید', 'info');
    } else {
      showToast('خطا در اجرای تسویه دسته‌ای', 'warn');
    }
  } catch (e) {
    showToast('خطا در ارتباط با سرور تسویه', 'warn');
  }
}

async function togglePublisher() {
  try {
    const res = await adminFetch('/api/publisher/toggle', { method: 'POST' });
    if (res.status === 403) {
      showToast('تولید واریز شبیه سازی شده در این استقرار غیرفعال است', 'warn');
      return;
    }
    if (!res.ok) {
      showToast('تغییر وضعیت انتشار انجام نشد', 'warn');
      return;
    }
    showToast('وضعیت انتشار پیام تغییر کرد', 'info');
    refresh();
  } catch (e) {
    showToast('خطا در ارتباط با سرور', 'warn');
  }
}

async function injectPoisonMessage() {
  try {
    const res = await adminFetch('/api/dlq/inject', { method: 'POST' });
    if (!res.ok) {
      showToast('تزریق پیام خراب انجام نشد', 'warn');
      return;
    }
    showToast('پیام خراب تستی به استریم تزریق شد', 'warn');
    setTimeout(refresh, 400);
  } catch (e) {
    showToast('خطا در ارتباط با سرور', 'warn');
  }
}

function openReplayModal(seq) {
  document.getElementById('replaySeq').value = seq;
  document.getElementById('replayPayload').value = dlqCache[seq] || '';
  const modal = document.getElementById('replayModal');
  modal.classList.remove('hidden');
  modal.classList.add('flex');
}

function closeReplayModal() {
  const modal = document.getElementById('replayModal');
  modal.classList.add('hidden');
  modal.classList.remove('flex');
}

async function submitReplay() {
  const seq = Number(document.getElementById('replaySeq').value);
  const payload = document.getElementById('replayPayload').value;
  try {
    const res = await adminFetch('/api/dlq/replay', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ dlq_sequence: seq, new_payload: payload })
    });
    const data = await res.json();
    if (!res.ok || !data.replayed) {
      showToast('خطای اعتبارسنجی: ' + (data.error || 'فرمت پیام نامعتبر است'), 'warn');
      return;
    }
    closeReplayModal();
    showToast('پیام معتبر بازپخش و از DLQ حذف شد', 'info');
    setTimeout(refresh, 400);
  } catch (e) {
    showToast('خطا در بازپخش پیام DLQ', 'warn');
  }
}

async function runGatewayLoadgen(requests, concurrency, mode) {
  showToast('در حال اجرای عملیات بر روی Gateway...', 'info');
  try {
    const res = await adminFetch('/api/gateway/loadgen', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ requests: requests, concurrency: concurrency, mode: mode })
    });
    if (res.status === 409) {
      showToast('یک تست بار در حال حاضر در حال اجراست', 'warn');
      return;
    }
    if (!res.ok) {
      showToast('اجرای تست بار مجاز نشد', 'warn');
      return;
    }
    const data = await res.json();
    const banner = document.getElementById('loadgenResultBanner');
    banner.classList.remove('hidden');
    banner.innerText = '[Loadgen Report in ' + data.elapsed_ms + 'ms | ' + data.rps.toFixed(1) + ' req/s] 202 Accepted: ' + data.accepted_202 + ' | Duplicates: ' + data.duplicates + ' | 429 RateLimit: ' + data.limited_429 + ' | 5xx Errors: ' + data.server_5xx;
    showToast('تست بار Gateway کامل شد', 'info');
    refresh();
  } catch(e) {
    showToast('خطا در برقراری ارتباط با Gateway', 'warn');
  }
}

setInterval(refresh, 1000);
refresh();
</script>
</body>
</html>`
