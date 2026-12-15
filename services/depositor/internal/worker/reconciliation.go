package worker

import (
	"context"
	"sync"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/services/depositor/internal/repository"
	"go.uber.org/zap"
)

// LedgerReconciler runs the independent ledger reconciliation (balances vs. settled deposits).
type LedgerReconciler interface {
	RunReconciliation(ctx context.Context, minInterval time.Duration) (repository.ReconciliationRun, bool, error)
}

// ReconciliationMetricsObserver records reconciliation outcomes.
type ReconciliationMetricsObserver interface {
	RecordReconciliationRun(result string, duration time.Duration)
}

// Reconciliation results.
const (
	ReconciliationResultOK          = "ok"
	ReconciliationResultDiscrepancy = "discrepancy"
	ReconciliationResultSkipped     = "skipped"
	ReconciliationResultError       = "error"
)

// ReconciliationWorker periodically recomputes every wallet from the source of truth. Every
// depositor replica runs one; the database function guarantees a single run per interval.
type ReconciliationWorker struct {
	reconciler LedgerReconciler
	observer   ReconciliationMetricsObserver
	interval   time.Duration
	logger     *zap.Logger

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func NewReconciliationWorker(
	reconciler LedgerReconciler,
	interval time.Duration,
	logger *zap.Logger,
	observer ReconciliationMetricsObserver,
) *ReconciliationWorker {
	if interval <= 0 {
		interval = time.Minute
	}
	return &ReconciliationWorker{
		reconciler: reconciler,
		observer:   observer,
		interval:   interval,
		logger:     logger,
		stopCh:     make(chan struct{}),
	}
}

func (rw *ReconciliationWorker) Start(ctx context.Context) {
	rw.wg.Add(1)
	go func() {
		defer rw.wg.Done()
		ticker := time.NewTicker(rw.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-rw.stopCh:
				return
			case <-ticker.C:
				rw.RunOnce(ctx)
			}
		}
	}()
}

// RunOnce performs one reconciliation attempt and returns its result label.
func (rw *ReconciliationWorker) RunOnce(ctx context.Context) string {
	runCtx, cancel := context.WithTimeout(ctx, rw.interval)
	defer cancel()

	start := time.Now()
	// 90% of the interval lets replicas with drifting timers still produce one run per interval.
	run, ran, err := rw.reconciler.RunReconciliation(runCtx, rw.interval*9/10)
	result := ReconciliationResultOK
	switch {
	case err != nil:
		if ctx.Err() != nil {
			return ReconciliationResultSkipped
		}
		result = ReconciliationResultError
		rw.logger.Error("Ledger reconciliation failed", zap.Error(err))
	case !ran:
		result = ReconciliationResultSkipped
	case run.DiscrepancyCount > 0 || run.SummaryDriftCount > 0:
		result = ReconciliationResultDiscrepancy
		rw.logger.Error("LEDGER DISCREPANCY: balances do not match settled deposits",
			zap.Int64("run_id", run.ID),
			zap.Int("discrepancy_count", run.DiscrepancyCount),
			zap.Int("summary_drift_count", run.SummaryDriftCount),
			zap.Int("wallets_checked", run.WalletsChecked),
		)
	default:
		rw.logger.Info("Ledger reconciliation passed",
			zap.Int64("run_id", run.ID),
			zap.Int("wallets_checked", run.WalletsChecked),
			zap.Int64("settled_deposits", run.SettledDeposits),
			zap.Duration("duration", run.Duration),
		)
	}
	if rw.observer != nil {
		rw.observer.RecordReconciliationRun(result, time.Since(start))
	}
	return result
}

// Stop ends the periodic loop and waits for an in-progress run.
func (rw *ReconciliationWorker) Stop() {
	rw.stopOnce.Do(func() { close(rw.stopCh) })
	rw.wg.Wait()
}
