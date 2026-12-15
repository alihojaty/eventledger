package grpcserver

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	depositv1 "github.com/alihojaty/reliable-deposit-processor/pkg/pb/deposit/v1"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeBroker struct {
	mu        sync.Mutex
	published int
}

func (f *fakeBroker) PublishDeposit(_ context.Context, _ string, _ []byte) (*jetstream.PubAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published++
	return &jetstream.PubAck{Sequence: uint64(f.published)}, nil
}
func (f *fakeBroker) PublishDepositAsync(string, []byte) (jetstream.PubAckFuture, error) {
	return nil, errors.New("not implemented")
}
func (f *fakeBroker) PublishAsyncComplete() <-chan struct{}               { return nil }
func (f *fakeBroker) PublishDLQ(context.Context, domain.DLQMessage) error { return nil }
func (f *fakeBroker) CreateOrUpdateDepositConsumer(context.Context, int) (jetstream.Consumer, error) {
	return nil, nil
}
func (f *fakeBroker) CreateOrUpdateDepositConsumerWithAckWait(context.Context, int, time.Duration) (jetstream.Consumer, error) {
	return nil, nil
}
func (f *fakeBroker) Close() {}

func (f *fakeBroker) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.published
}

// fakeStore emulates the shared KV bucket: the first fingerprint for a key wins.
type fakeStore struct {
	mu       sync.Mutex
	bindings map[string]string
	err      error
}

func (s *fakeStore) Claim(_ context.Context, eventID, fingerprint string) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.bindings[eventID]; ok {
		return existing == fingerprint, nil
	}
	s.bindings[eventID] = fingerprint
	return true, nil
}

func depositRequest(eventID, amount string) *depositv1.PublishDepositRequest {
	return &depositv1.PublishDepositRequest{
		EventId:   eventID,
		UserId:    7,
		Currency:  "USDT",
		Amount:    amount,
		CreatedAt: timestamppb.Now(),
	}
}

// Regression test for audit finding H3: two publisher replicas share the durable store, so a key
// reused with a different payload on another replica is rejected with AlreadyExists (409).
func TestPublishDeposit_DurableStoreRejectsConflictAcrossReplicas(t *testing.T) {
	store := &fakeStore{bindings: map[string]string{}}
	b := &fakeBroker{}
	replicaA := NewServer(b, zap.NewNop())
	replicaB := NewServer(b, zap.NewNop())
	replicaA.SetIdempotencyStore(store)
	replicaB.SetIdempotencyStore(store)

	ctx := context.Background()
	if _, err := replicaA.PublishDeposit(ctx, depositRequest("evt-shared-1", "10")); err != nil {
		t.Fatalf("first request: %v", err)
	}
	if _, err := replicaB.PublishDeposit(ctx, depositRequest("evt-shared-1", "10.000")); err != nil {
		t.Fatalf("retry with the same (normalized) payload on another replica must pass: %v", err)
	}
	_, err := replicaB.PublishDeposit(ctx, depositRequest("evt-shared-1", "999"))
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting payload on another replica: expected AlreadyExists, got %v", err)
	}
	if got := b.count(); got != 2 {
		t.Fatalf("the conflicting request must never reach the broker: published %d times", got)
	}
}

func TestPublishDeposit_DurableStoreUnavailableFailsClosed(t *testing.T) {
	b := &fakeBroker{}
	srv := NewServer(b, zap.NewNop())
	srv.SetIdempotencyStore(&fakeStore{err: errors.New("kv unavailable")})

	_, err := srv.PublishDeposit(context.Background(), depositRequest("evt-down-1", "10"))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable when the idempotency store fails, got %v", err)
	}
	if b.count() != 0 {
		t.Fatal("nothing may be published while the idempotency store is unavailable")
	}

	// The failed attempt must not poison the in-memory guard for a later retry.
	srv.SetIdempotencyStore(&fakeStore{bindings: map[string]string{}})
	if _, err := srv.PublishDeposit(context.Background(), depositRequest("evt-down-1", "11")); err != nil {
		t.Fatalf("retry after recovery: %v", err)
	}
}
