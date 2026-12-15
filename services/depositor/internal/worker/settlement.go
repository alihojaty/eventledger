package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"go.uber.org/zap"
)

type DepositSettler interface {
	SettlePendingDeposits(ctx context.Context) (int64, error)
}

type SettlementMetricsObserver interface {
	RecordSettlementRun(settledCount int64, duration time.Duration, err error)
}

type SettlementWorker struct {
	settler  DepositSettler
	observer SettlementMetricsObserver
	interval time.Duration
	logger   *zap.Logger

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// Liveness bookkeeping (unix nanoseconds): when the current cycle started (0 = idle) and when
	// the last cycle finished, successfully or not.
	cycleStartedNs  atomic.Int64
	lastCycleDoneNs atomic.Int64
}

// maxSettlementCycle bounds one cycle including adaptive retries (8 halvings x 15s timeout).
const maxSettlementCycle = 5 * time.Minute

// Liveness reports an error when the settlement loop is stuck: no cycle has finished for three
// intervals and no cycle is in progress, or the running cycle exceeds maxSettlementCycle. Failing
// dependencies do not make it unhealthy (a cycle that errors still finishes), so a database or NATS
// outage does not cause restart loops.
func (sw *SettlementWorker) Liveness(now time.Time) error {
	lastDone := sw.lastCycleDoneNs.Load()
	if lastDone == 0 {
		return nil // not started yet (still connecting to NATS/Postgres at startup)
	}
	if started := sw.cycleStartedNs.Load(); started != 0 {
		if running := now.Sub(time.Unix(0, started)); running > maxSettlementCycle {
			return fmt.Errorf("settlement cycle running for %s", running.Round(time.Second))
		}
		return nil
	}
	if idle := now.Sub(time.Unix(0, lastDone)); idle > 3*sw.interval+5*time.Second {
		return fmt.Errorf("no settlement cycle for %s", idle.Round(time.Second))
	}
	return nil
}

func NewSettlementWorker(
	settler DepositSettler,
	interval time.Duration,
	logger *zap.Logger,
	observers ...SettlementMetricsObserver,
) *SettlementWorker {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	var obs SettlementMetricsObserver
	if len(observers) > 0 {
		obs = observers[0]
	}
	return &SettlementWorker{
		settler:  settler,
		observer: obs,
		interval: interval,
		logger:   logger,
		stopCh:   make(chan struct{}),
	}
}

func (sw *SettlementWorker) Start(ctx context.Context) {
	sw.lastCycleDoneNs.Store(time.Now().UnixNano())
	sw.wg.Add(1)
	go func() {
		defer sw.wg.Done()

		ticker := time.NewTicker(sw.interval)
		defer ticker.Stop()

		sw.logger.Info("Periodic PL/pgSQL batch settlement worker started",
			zap.Duration("settlement_interval", sw.interval),
		)

		for {
			select {
			case <-ctx.Done():
				return
			case <-sw.stopCh:
				return
			case <-ticker.C:
				sw.runCycle(ctx)
			}
		}
	}()
}

func (sw *SettlementWorker) runCycle(ctx context.Context) {
	start := time.Now()
	sw.cycleStartedNs.Store(start.UnixNano())
	defer func() {
		sw.lastCycleDoneNs.Store(time.Now().UnixNano())
		sw.cycleStartedNs.Store(0)
	}()
	settledCount, err := sw.settler.SettlePendingDeposits(ctx)
	duration := time.Since(start)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		// Batches settled before the failure are real: report them, not 0.
		if sw.observer != nil {
			sw.observer.RecordSettlementRun(settledCount, duration, err)
		}
		if errors.Is(err, domain.ErrSettlementInProgress) {
			// Another replica is settling; recorded as "skipped", which neither counts as a
			// success nor refreshes the last-success timestamp.
			return
		}
		sw.logger.Error("Periodic batch settlement cycle failed",
			zap.Int64("settled_before_failure", settledCount),
			zap.Error(err),
			zap.Duration("duration", duration),
		)
		return
	}

	if sw.observer != nil {
		sw.observer.RecordSettlementRun(settledCount, duration, nil)
	}

	if settledCount > 0 {
		sw.logger.Info("Periodic batch settlement cycle completed",
			zap.Int64("settled_deposits", settledCount),
			zap.Duration("duration", duration),
		)
	}
}

// StopAndFlush stops the periodic ticker and executes one final settlement pass
// so all committed deposits are settled into user balances before shutdown.
func (sw *SettlementWorker) StopAndFlush(ctx context.Context) {
	sw.stopOnce.Do(func() {
		close(sw.stopCh)
	})
	sw.wg.Wait()

	start := time.Now()
	settledCount, err := sw.settler.SettlePendingDeposits(ctx)
	duration := time.Since(start)
	if sw.observer != nil {
		sw.observer.RecordSettlementRun(settledCount, duration, err)
	}
	if errors.Is(err, domain.ErrSettlementInProgress) {
		sw.logger.Info("Final settlement flush skipped: another replica is settling")
		return
	}
	if err != nil {
		sw.logger.Warn("Final settlement flush on shutdown encountered an error",
			zap.Error(err),
		)
		return
	}
	if settledCount > 0 {
		sw.logger.Info("Final settlement flush completed on shutdown",
			zap.Int64("settled_deposits", settledCount),
			zap.Duration("duration", duration),
		)
	}
}
