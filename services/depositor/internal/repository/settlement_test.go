package repository

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"go.uber.org/zap"
)

// Audit finding M4: when large settlement batches time out, the batch shrinks until it fits, the
// whole backlog is settled within the same call, and the size grows back after the backlog drains.
func TestSettleAdaptively_ShrinksOnTimeoutAndDrainsBacklog(t *testing.T) {
	remaining := int64(130_000)
	var calls []int64
	settle := func(_ context.Context, limit int64) (int64, error) {
		calls = append(calls, limit)
		if limit > 25_000 { // the disk is too slow for bigger batches
			return 0, context.DeadlineExceeded
		}
		n := min(limit, remaining)
		remaining -= n
		return n, nil
	}

	var limit atomic.Int64
	total, err := settleAdaptively(context.Background(), &limit, settle, zap.NewNop())
	if err != nil {
		t.Fatalf("settleAdaptively: %v", err)
	}
	if total != 130_000 || remaining != 0 {
		t.Fatalf("expected the whole backlog settled, total=%d remaining=%d (calls %v)", total, remaining, calls)
	}
	if calls[0] != settlementBatchLimit || calls[1] != 50_000 || calls[2] != 25_000 {
		t.Fatalf("expected 100000 -> 50000 -> 25000, got %v", calls)
	}
	if got := limit.Load(); got != 50_000 {
		t.Fatalf("after draining the limit should grow back to 50000, got %d", got)
	}
}

func TestSettleAdaptively_GivesUpAtMinimumBatch(t *testing.T) {
	var limit atomic.Int64
	_, err := settleAdaptively(context.Background(), &limit, func(context.Context, int64) (int64, error) {
		return 0, context.DeadlineExceeded
	}, zap.NewNop())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the timeout to be returned once the minimum batch also times out, got %v", err)
	}
	if limit.Load() != settlementMinBatch {
		t.Fatalf("expected the limit to stop at %d, got %d", settlementMinBatch, limit.Load())
	}
}

func TestSettleAdaptively_DoesNotRetryOtherErrors(t *testing.T) {
	var limit atomic.Int64
	calls := 0
	_, err := settleAdaptively(context.Background(), &limit, func(context.Context, int64) (int64, error) {
		calls++
		return 0, errors.New("numeric field overflow")
	}, zap.NewNop())
	if err == nil || calls != 1 {
		t.Fatalf("non-timeout errors must be returned immediately, calls=%d err=%v", calls, err)
	}
}
