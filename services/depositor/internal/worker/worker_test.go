package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/alihojaty/reliable-deposit-processor/services/depositor/internal/metrics"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type mockMsg struct {
	data        []byte
	acked       bool
	naked       bool
	nakDelay    time.Duration
	actionOrder *[]string
}

func (m *mockMsg) Data() []byte { return m.data }

func (m *mockMsg) Ack() error {
	m.acked = true
	if m.actionOrder != nil {
		*m.actionOrder = append(*m.actionOrder, "ACK")
	}
	return nil
}

func (m *mockMsg) NakWithDelay(delay time.Duration) error {
	m.naked = true
	m.nakDelay = delay
	if m.actionOrder != nil {
		*m.actionOrder = append(*m.actionOrder, "NAK_WITH_DELAY")
	}
	return nil
}

type mockRepo struct {
	processErr error
	called     bool
}

func (r *mockRepo) ProcessDeposit(_ context.Context, _ *domain.DepositEvent) error {
	r.called = true
	return r.processErr
}

func (r *mockRepo) GetBalance(_ context.Context, _ int, _ string) (decimal.Decimal, error) {
	return decimal.Zero, nil
}

func (r *mockRepo) Close() error { return nil }

type mockBroker struct {
	dlqMessages []domain.DLQMessage
	dlqErr      error
	actionOrder *[]string
}

func (b *mockBroker) PublishDeposit(_ context.Context, _ string, _ []byte) (*jetstream.PubAck, error) {
	return nil, nil
}

func (b *mockBroker) PublishDepositAsync(_ string, _ []byte) (jetstream.PubAckFuture, error) {
	return nil, nil
}

func (b *mockBroker) PublishAsyncComplete() <-chan struct{} {
	return nil
}

func (b *mockBroker) PublishDLQ(_ context.Context, dlqMsg domain.DLQMessage) error {
	if b.dlqErr != nil {
		return b.dlqErr
	}
	b.dlqMessages = append(b.dlqMessages, dlqMsg)
	if b.actionOrder != nil {
		*b.actionOrder = append(*b.actionOrder, "PUBLISH_DLQ")
	}
	return nil
}

func (b *mockBroker) CreateOrUpdateDepositConsumer(_ context.Context, _ int) (jetstream.Consumer, error) {
	return nil, nil
}

func (b *mockBroker) CreateOrUpdateDepositConsumerWithAckWait(_ context.Context, _ int, _ time.Duration) (jetstream.Consumer, error) {
	return nil, nil
}

func (b *mockBroker) Close() {}

func TestProcessor_TemporaryDatabaseFailure_NakWithDelay(t *testing.T) {
	core, recordedLogs := observer.New(zap.InfoLevel)
	testLogger := zap.New(core)

	repo := &mockRepo{processErr: errors.New("connection refused: database is down")}
	mb := &mockBroker{}
	retryDelay := 5 * time.Second
	collector := metrics.NewCollector()

	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, mb, retryDelay, testLogger, collector)

	validPayload := []byte(`{
		"event_id": "evt-db-down-1",
		"user_id": 7,
		"currency": "USDT",
		"amount": "125.50",
		"created_at": "2026-10-04T10:00:00Z"
	}`)
	msg := &mockMsg{data: validPayload}

	proc.HandleMessage(1, msg)
	wg.Wait()

	if msg.acked {
		t.Fatalf("expected message NOT to be ACKed when database fails")
	}
	if !msg.naked {
		t.Fatalf("expected message to be NakWithDelay when database fails")
	}
	if msg.nakDelay != retryDelay {
		t.Errorf("expected NakWithDelay duration %v, got %v", retryDelay, msg.nakDelay)
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultRetry)); got != 1 {
		t.Errorf("expected depositor_messages_total{result=\"retry\"} == 1, got %v", got)
	}

	assertLogExists(t, recordedLogs, "Temporary failure")
	assertLogExists(t, recordedLogs, "Retry started")
}

func TestProcessor_InvalidMessage_MovesToDLQThenAck(t *testing.T) {
	core, recordedLogs := observer.New(zap.InfoLevel)
	testLogger := zap.New(core)

	var order []string
	repo := &mockRepo{}
	mb := &mockBroker{actionOrder: &order}
	collector := metrics.NewCollector()

	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, mb, 5*time.Second, testLogger, collector)

	invalidPayload := []byte(`{
		"event_id": "evt-doge-99",
		"user_id": 7,
		"currency": "DOGE",
		"amount": "100.00",
		"created_at": "2026-10-04T10:00:00Z"
	}`)
	msg := &mockMsg{data: invalidPayload, actionOrder: &order}

	proc.HandleMessage(2, msg)
	wg.Wait()

	if repo.called {
		t.Fatalf("expected repository NOT to be called for invalid message")
	}
	if len(mb.dlqMessages) != 1 {
		t.Fatalf("expected 1 message published to DLQ, got %d", len(mb.dlqMessages))
	}
	if !strings.Contains(mb.dlqMessages[0].Reason, "unsupported currency") {
		t.Errorf("expected DLQ reason to mention unsupported currency, got %q", mb.dlqMessages[0].Reason)
	}
	if mb.dlqMessages[0].OriginalEvent != string(invalidPayload) {
		t.Errorf("expected DLQ original_event to match raw payload")
	}
	if len(order) != 2 || order[0] != "PUBLISH_DLQ" || order[1] != "ACK" {
		t.Fatalf("expected strict execution order [PUBLISH_DLQ, ACK], got %v", order)
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultDLQ)); got != 1 {
		t.Errorf("expected depositor_messages_total{result=\"dlq\"} == 1, got %v", got)
	}

	assertLogExists(t, recordedLogs, "Invalid message")
	assertLogExists(t, recordedLogs, "Message moved to DLQ")
}

func TestProcessor_InvalidMessage_DLQPublishFails_DoesNotAck(t *testing.T) {
	repo := &mockRepo{}
	mb := &mockBroker{dlqErr: errors.New("nats connection timeout")}
	collector := metrics.NewCollector()

	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, mb, 3*time.Second, zap.NewNop(), collector)

	msg := &mockMsg{data: []byte(`{corrupted_json`)}
	proc.HandleMessage(1, msg)
	wg.Wait()

	if msg.acked {
		t.Fatalf("expected invalid message NOT to be ACKed when PublishDLQ fails")
	}
	if !msg.naked {
		t.Fatalf("expected message to be NakWithDelay when PublishDLQ fails")
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultRetry)); got != 1 {
		t.Errorf("expected depositor_messages_total{result=\"retry\"} == 1 when DLQ publish fails, got %v", got)
	}
}

func TestProcessor_DuplicateEvent_AckWithoutBalanceChange(t *testing.T) {
	core, recordedLogs := observer.New(zap.InfoLevel)
	testLogger := zap.New(core)

	repo := &mockRepo{processErr: domain.ErrDuplicateEvent}
	mb := &mockBroker{}
	collector := metrics.NewCollector()

	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, mb, 5*time.Second, testLogger, collector)

	validPayload := []byte(`{
		"event_id": "evt-dup-77",
		"user_id": 3,
		"currency": "BTC",
		"amount": "0.5",
		"created_at": "2026-10-04T10:00:00Z"
	}`)
	msg := &mockMsg{data: validPayload}

	proc.HandleMessage(1, msg)
	wg.Wait()

	if !msg.acked {
		t.Fatalf("expected duplicate message to be ACKed")
	}
	if msg.naked {
		t.Fatalf("expected duplicate message NOT to be NAKed")
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultDuplicate)); got != 1 {
		t.Errorf("expected depositor_messages_total{result=\"duplicate\"} == 1, got %v", got)
	}

	assertLogExists(t, recordedLogs, "Duplicate message detected")
}

type fakeWorkerStopper struct {
	workerCount int
	stopped     map[int]bool
}

func (f *fakeWorkerStopper) StopWorker(workerID int) error {
	if workerID < 1 || workerID > f.workerCount {
		return ErrInvalidWorkerID
	}
	if f.stopped[workerID] {
		return ErrWorkerAlreadyStopped
	}
	f.stopped[workerID] = true
	return nil
}

func (f *fakeWorkerStopper) WorkerCount() int {
	return f.workerCount
}

func TestTerminalController_Commands(t *testing.T) {
	stopper := &fakeWorkerStopper{
		workerCount: 3,
		stopped:     make(map[int]bool),
	}

	userInput := "2\n2\nabc\n4\n-1\n1\n"
	inBuf := strings.NewReader(userInput)
	var outBuf bytes.Buffer

	tc := NewTerminalController(stopper, inBuf, &outBuf, zap.NewNop())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	tc.Start(ctx)

	output := outBuf.String()

	if !stopper.stopped[2] || !stopper.stopped[1] {
		t.Errorf("expected workers 1 and 2 to be stopped, got map: %v", stopper.stopped)
	}
	if stopper.stopped[3] {
		t.Errorf("expected worker 3 to remain active")
	}

	expectedAlreadyStoppedMsg := "Worker 2 is already stopped."
	if !strings.Contains(output, expectedAlreadyStoppedMsg) {
		t.Errorf("expected terminal output to contain %q, got:\n%s", expectedAlreadyStoppedMsg, output)
	}

	if !strings.Contains(output, `Invalid input "abc"`) {
		t.Errorf("expected warning for non-numeric input 'abc', got:\n%s", output)
	}
	if !strings.Contains(output, "Invalid worker number 4") {
		t.Errorf("expected warning for out-of-range worker 4, got:\n%s", output)
	}
	if !strings.Contains(output, "Invalid worker number -1") {
		t.Errorf("expected warning for negative worker -1, got:\n%s", output)
	}
}

func assertLogExists(t *testing.T, logs *observer.ObservedLogs, expectedMessage string) {
	t.Helper()
	for _, entry := range logs.All() {
		if entry.Message == expectedMessage {
			return
		}
	}
	t.Errorf("expected log message %q to be recorded, but it was not found", expectedMessage)
}

// Audit finding H3: a reused event_id with a different payload is quarantined in the DLQ with
// IDEMPOTENCY_CONFLICT and acknowledged, never silently acked as a harmless duplicate.
func TestProcessor_IdempotencyConflict_MovesToDLQThenAck(t *testing.T) {
	var order []string
	repo := &mockRepo{processErr: domain.ErrIdempotencyConflict}
	mb := &mockBroker{actionOrder: &order}
	collector := metrics.NewCollector()

	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, mb, 5*time.Second, zap.NewNop(), collector)

	msg := &mockMsg{data: []byte(`{"event_id":"evt-conflict-1","user_id":3,"currency":"BTC","amount":"999","created_at":"2026-10-04T10:00:00Z"}`), actionOrder: &order}
	proc.HandleMessage(1, msg)
	wg.Wait()

	if len(mb.dlqMessages) != 1 || mb.dlqMessages[0].ErrorCode != "IDEMPOTENCY_CONFLICT" || mb.dlqMessages[0].EventID != "evt-conflict-1" {
		t.Fatalf("expected one IDEMPOTENCY_CONFLICT DLQ message, got %+v", mb.dlqMessages)
	}
	if strings.Join(order, ",") != "PUBLISH_DLQ,ACK" {
		t.Fatalf("expected DLQ publish before ACK, got %v", order)
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultIdempotencyConflict)); got != 1 {
		t.Errorf("expected depositor_messages_total{result=\"idempotency_conflict\"} == 1, got %v", got)
	}
	if got := testutil.ToFloat64(collector.MessagesTotal.WithLabelValues(metrics.ResultDuplicate)); got != 0 {
		t.Errorf("a conflict must not be counted as a duplicate, got %v", got)
	}
}

type slowRepo struct {
	calls atomic.Int64
}

func (r *slowRepo) ProcessDeposit(_ context.Context, _ *domain.DepositEvent) error {
	r.calls.Add(1)
	time.Sleep(2 * time.Millisecond)
	return nil
}
func (r *slowRepo) GetBalance(context.Context, int, string) (decimal.Decimal, error) {
	return decimal.Zero, nil
}
func (r *slowRepo) Close() error { return nil }

type countingMsg struct {
	data   []byte
	acks   atomic.Int64
	naks   atomic.Int64
	nakDur atomic.Int64
}

func (m *countingMsg) Data() []byte { return m.data }
func (m *countingMsg) Ack() error   { m.acks.Add(1); return nil }
func (m *countingMsg) NakWithDelay(d time.Duration) error {
	m.naks.Add(1)
	m.nakDur.Store(int64(d))
	return nil
}

// Audit finding M1: messages delivered while shutdown runs must neither race with the in-flight
// WaitGroup (sync: WaitGroup misuse) nor be processed after StopAccepting; they are handed back
// immediately with NAK(0).
func TestProcessor_StopAcceptingIsRaceFreeAndNaksLateMessages(t *testing.T) {
	repo := &slowRepo{}
	var wg sync.WaitGroup
	proc := NewProcessor(context.Background(), &wg, repo, &mockBroker{}, 5*time.Second, zap.NewNop(), nil)
	payload := []byte(`{"event_id":"evt-shutdown","user_id":1,"currency":"USDT","amount":"1","created_at":"2026-10-04T10:00:00Z"}`)

	var senders sync.WaitGroup
	msgs := make([]*countingMsg, 400)
	for i := range msgs {
		msgs[i] = &countingMsg{data: payload}
		senders.Add(1)
		go func(m *countingMsg) {
			defer senders.Done()
			proc.HandleMessage(1, m)
		}(msgs[i])
		if i == 200 {
			proc.StopAccepting()
			wg.Wait() // must not panic or return while a registered message is still running
		}
	}
	senders.Wait()
	wg.Wait()

	var acked, naked int64
	for _, m := range msgs {
		acked += m.acks.Load()
		naked += m.naks.Load()
		if m.naks.Load() == 1 && m.nakDur.Load() != 0 {
			t.Fatalf("late messages must be NAKed without delay, got %v", time.Duration(m.nakDur.Load()))
		}
	}
	if acked+naked != int64(len(msgs)) {
		t.Fatalf("every message must be acked or handed back: acked=%d naked=%d", acked, naked)
	}
	if acked != repo.calls.Load() {
		t.Fatalf("only processed messages may be acked: acked=%d processed=%d", acked, repo.calls.Load())
	}
	if naked == 0 {
		t.Fatal("expected messages arriving after StopAccepting to be NAKed")
	}
}

type redeliveredMsg struct {
	mockMsg
	delivered uint64
}

func (m *redeliveredMsg) Subject() string { return "deposits.events" }
func (m *redeliveredMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.delivered, Stream: "DEPOSITS"}, nil
}

// Audit finding M3: transient failures back off exponentially with the delivery count.
func TestProcessor_TemporaryFailure_BacksOffExponentially(t *testing.T) {
	payload := []byte(`{"event_id":"evt-backoff","user_id":1,"currency":"USDT","amount":"1","created_at":"2026-10-04T10:00:00Z"}`)
	cases := map[uint64]time.Duration{1: 5 * time.Second, 2: 10 * time.Second, 4: 40 * time.Second, 50: 2 * time.Minute}
	for delivered, want := range cases {
		var wg sync.WaitGroup
		proc := NewProcessor(context.Background(), &wg, &mockRepo{processErr: errors.New("connection refused")}, &mockBroker{}, 5*time.Second, zap.NewNop(), nil)
		msg := &redeliveredMsg{mockMsg: mockMsg{data: payload}, delivered: delivered}
		proc.HandleMessage(1, msg)
		if !msg.naked || msg.nakDelay != want {
			t.Errorf("delivery %d: expected NAK after %v, got naked=%v delay=%v", delivered, want, msg.naked, msg.nakDelay)
		}
	}
}

// Audit finding M3: a deposit the database permanently rejects is dead-lettered once instead of
// being redelivered forever.
func TestProcessor_PersistenceRejected_MovesToDLQThenAck(t *testing.T) {
	var order []string
	mb := &mockBroker{actionOrder: &order}
	var wg sync.WaitGroup
	repo := &mockRepo{processErr: fmt.Errorf("%w: check constraint violated", domain.ErrPersistenceRejected)}
	proc := NewProcessor(context.Background(), &wg, repo, mb, 5*time.Second, zap.NewNop(), nil)

	msg := &mockMsg{data: []byte(`{"event_id":"evt-rejected","user_id":1,"currency":"USDT","amount":"1","created_at":"2026-10-04T10:00:00Z"}`), actionOrder: &order}
	proc.HandleMessage(1, msg)

	if len(mb.dlqMessages) != 1 || mb.dlqMessages[0].ErrorCode != "PERSISTENCE_REJECTED" {
		t.Fatalf("expected one PERSISTENCE_REJECTED DLQ message, got %+v", mb.dlqMessages)
	}
	if strings.Join(order, ",") != "PUBLISH_DLQ,ACK" || msg.naked {
		t.Fatalf("expected DLQ publish then ACK without NAK, got %v naked=%v", order, msg.naked)
	}
}

type blockingSettler struct{ release chan struct{} }

func (b *blockingSettler) SettlePendingDeposits(ctx context.Context) (int64, error) {
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	return 0, nil
}

// Audit finding: the depositor had no healthcheck. Liveness tracks the settlement loop: healthy
// before start and while cycles complete (even failing ones), unhealthy when it stops cycling.
func TestSettlementWorker_Liveness(t *testing.T) {
	settler := &blockingSettler{release: make(chan struct{})}
	sw := NewSettlementWorker(settler, 20*time.Millisecond, zap.NewNop())
	now := time.Now()

	if err := sw.Liveness(now); err != nil {
		t.Fatalf("not started yet must count as healthy: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sw.Start(ctx)
	if err := sw.Liveness(time.Now()); err != nil {
		t.Fatalf("freshly started worker must be healthy: %v", err)
	}

	time.Sleep(60 * time.Millisecond) // the first cycle is now blocked inside SettlePendingDeposits
	if err := sw.Liveness(time.Now()); err != nil {
		t.Fatalf("a cycle in progress within maxSettlementCycle is healthy: %v", err)
	}
	if err := sw.Liveness(time.Now().Add(maxSettlementCycle + time.Minute)); err == nil {
		t.Fatal("a cycle running longer than maxSettlementCycle must be reported as stuck")
	}

	close(settler.release)
	time.Sleep(50 * time.Millisecond)
	cancel()
	sw.wg.Wait()
	if err := sw.Liveness(time.Now().Add(time.Minute)); err == nil {
		t.Fatal("no cycle for three intervals must be reported as stuck")
	}
}

type scriptedSettler struct {
	settled int64
	err     error
}

func (s *scriptedSettler) SettlePendingDeposits(context.Context) (int64, error) {
	return s.settled, s.err
}

// Low-severity audit findings: a run skipped because another replica holds the settlement lock
// must not look like a success (it used to refresh the last-success timestamp), and deposits
// settled before a failure must still be counted (they used to be recorded as 0).
func TestSettlementWorker_RecordsSkippedAndPartialRunsHonestly(t *testing.T) {
	collector := metrics.NewCollector()

	skipped := NewSettlementWorker(&scriptedSettler{err: domain.ErrSettlementInProgress}, time.Second, zap.NewNop(), collector)
	skipped.runCycle(context.Background())
	if got := testutil.ToFloat64(collector.SettlementRunsTotal.WithLabelValues(metrics.SettlementResultSkipped)); got != 1 {
		t.Fatalf("expected one skipped run, got %v", got)
	}
	if got := testutil.ToFloat64(collector.SettlementLastSuccessUnixTime); got != 0 {
		t.Fatalf("a skipped run must not refresh the last-success timestamp, got %v", got)
	}

	partial := NewSettlementWorker(&scriptedSettler{settled: 300, err: errors.New("connection reset")}, time.Second, zap.NewNop(), collector)
	partial.runCycle(context.Background())
	if got := testutil.ToFloat64(collector.SettledDepositsTotal); got != 300 {
		t.Fatalf("deposits settled before a failure must be counted, got %v", got)
	}
	if got := testutil.ToFloat64(collector.SettlementRunsTotal.WithLabelValues(metrics.SettlementResultError)); got != 1 {
		t.Fatalf("expected one failed run, got %v", got)
	}
}
