package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/alihojaty/reliable-deposit-processor/pkg/testenv"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
)

func setupTestRepo(t *testing.T) *PostgresRepository {
	t.Helper()

	dbURL := testenv.DatabaseURL(t)

	migrationsPath := "file://../../migrations"
	ctx := context.Background()
	nopLogger := zap.NewNop()

	repo, err := NewPostgresRepository(ctx, dbURL, migrationsPath, nopLogger)
	if err != nil {
		t.Fatalf("failed to connect to test database: %v", err)
	}

	lockConn, err := repo.DB().Conn(ctx)
	if err != nil {
		_ = repo.Close()
		t.Fatalf("failed to acquire dedicated lock connection: %v", err)
	}
	if _, err := lockConn.ExecContext(ctx, "SELECT pg_advisory_lock(998877)"); err != nil {
		_ = lockConn.Close()
		_ = repo.Close()
		t.Fatalf("failed to acquire postgres advisory lock: %v", err)
	}

	_, err = repo.DB().ExecContext(ctx, "TRUNCATE TABLE deposits, balances RESTART IDENTITY CASCADE")
	if err != nil {
		_, _ = lockConn.ExecContext(ctx, "SELECT pg_advisory_unlock(998877)")
		_ = lockConn.Close()
		_ = repo.Close()
		t.Fatalf("failed to truncate tables before test: %v", err)
	}

	t.Cleanup(func() {
		_, _ = lockConn.ExecContext(ctx, "SELECT pg_advisory_unlock(998877)")
		_ = lockConn.Close()
		_ = repo.Close()
	})

	return repo
}

func TestProcessDeposit_DuplicateEvent_Idempotency(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	amount := decimal.RequireFromString("125.50")
	event := &domain.DepositEvent{
		EventID:   "evt-dup-test-001",
		UserID:    7,
		Currency:  domain.CurrencyUSDT,
		Amount:    amount,
		CreatedAt: time.Now().UTC(),
	}

	if err := repo.ProcessDeposit(ctx, event); err != nil {
		t.Fatalf("expected first deposit to succeed, got error: %v", err)
	}

	err := repo.ProcessDeposit(ctx, event)
	if !errors.Is(err, domain.ErrDuplicateEvent) {
		t.Fatalf("expected domain.ErrDuplicateEvent on duplicate event, got: %v", err)
	}

	// پیش از اجرای تسویه دوره‌ای، موجودی کاربر هنوز تغییر نکرده است (is_settled = FALSE)
	preSettleBal, err := repo.GetBalance(ctx, 7, domain.CurrencyUSDT)
	if err != nil {
		t.Fatalf("failed to get pre-settlement balance: %v", err)
	}
	if !preSettleBal.Equal(decimal.Zero) {
		t.Fatalf("expected pre-settlement balance to be 0, got %s", preSettleBal.String())
	}

	// اجرای تابع PL/pgSQL تسویه دسته‌ای
	settled, err := repo.SettlePendingDeposits(ctx)
	if err != nil {
		t.Fatalf("failed to settle pending deposits: %v", err)
	}
	if settled != 1 {
		t.Fatalf("expected 1 settled deposit, got %d", settled)
	}

	balance, err := repo.GetBalance(ctx, 7, domain.CurrencyUSDT)
	if err != nil {
		t.Fatalf("failed to get balance: %v", err)
	}
	if !balance.Equal(amount) {
		t.Errorf("expected balance to be %s, but got %s", amount.String(), balance.String())
	}

	// اجرای مجدد تسویه نباید رکوردهای is_settled = TRUE را دوباره اعمال کند
	settledAgain, err := repo.SettlePendingDeposits(ctx)
	if err != nil {
		t.Fatalf("failed on second settlement call: %v", err)
	}
	if settledAgain != 0 {
		t.Fatalf("expected 0 settled deposits on second call, got %d", settledAgain)
	}
}

func TestProcessDeposit_ConcurrentDuplicateEvent_ExactlyOnceEffect(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	const goroutines = 50
	amount := decimal.RequireFromString("250.75")
	sharedEvent := &domain.DepositEvent{
		EventID:   "evt-concurrent-dup-001",
		UserID:    12,
		Currency:  domain.CurrencyUSDT,
		Amount:    amount,
		CreatedAt: time.Now().UTC(),
	}

	var wg sync.WaitGroup
	startCh := make(chan struct{})
	var successCount atomic.Int32
	var dupCount atomic.Int32
	errCh := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh

			err := repo.ProcessDeposit(ctx, sharedEvent)
			if err == nil {
				successCount.Add(1)
			} else if errors.Is(err, domain.ErrDuplicateEvent) {
				dupCount.Add(1)
			} else {
				errCh <- err
			}
		}()
	}

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("unexpected database error during concurrent duplicate test: %v", err)
	}

	if successCount.Load() != 1 {
		t.Fatalf("expected exactly 1 successful insert, got %d", successCount.Load())
	}
	if dupCount.Load() != goroutines-1 {
		t.Fatalf("expected %d duplicate detections, got %d", goroutines-1, dupCount.Load())
	}

	settled, err := repo.SettlePendingDeposits(ctx)
	if err != nil {
		t.Fatalf("failed to settle pending deposits: %v", err)
	}
	if settled != 1 {
		t.Fatalf("expected exactly 1 settled deposit, got %d", settled)
	}

	balance, err := repo.GetBalance(ctx, 12, domain.CurrencyUSDT)
	if err != nil {
		t.Fatalf("failed to get balance: %v", err)
	}
	if !balance.Equal(amount) {
		t.Fatalf("expected balance %s, got %s", amount.String(), balance.String())
	}
}

func TestProcessDeposit_1000ConcurrentDeposits_NoLostUpdates(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	const (
		concurrentDeposits = 1000
		targetUserID       = 7
		targetCurrency     = domain.CurrencyBTC
	)

	singleAmount := decimal.RequireFromString("10.12345678")
	expectedFinalBalance := singleAmount.Mul(decimal.NewFromInt(concurrentDeposits))

	var wg sync.WaitGroup
	errCh := make(chan error, concurrentDeposits)
	startCh := make(chan struct{})

	for i := 1; i <= concurrentDeposits; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			<-startCh

			ev := &domain.DepositEvent{
				EventID:   fmt.Sprintf("evt-concurrent-%04d", seq),
				UserID:    targetUserID,
				Currency:  targetCurrency,
				Amount:    singleAmount,
				CreatedAt: time.Now().UTC(),
			}

			if err := repo.ProcessDeposit(ctx, ev); err != nil {
				errCh <- fmt.Errorf("goroutine %d failed: %w", seq, err)
			}
		}(i)
	}

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("unexpected error during concurrent deposits: %v", err)
	}

	// تمام ۱۰۰۰ تراکنش کاربر ۷ فقط با یک آپدیت دسته‌ای در PL/pgSQL روی موجودی اعمال می‌شوند
	settled, err := repo.SettlePendingDeposits(ctx)
	if err != nil {
		t.Fatalf("failed to settle 1000 concurrent deposits: %v", err)
	}
	if settled != concurrentDeposits {
		t.Fatalf("expected %d settled deposits, got %d", concurrentDeposits, settled)
	}

	actualBalance, err := repo.GetBalance(ctx, targetUserID, targetCurrency)
	if err != nil {
		t.Fatalf("failed to fetch final balance: %v", err)
	}

	if !actualBalance.Equal(expectedFinalBalance) {
		t.Fatalf("LOST UPDATE DETECTED! Expected final balance %s, but got %s",
			expectedFinalBalance.String(), actualBalance.String())
	}

	t.Logf("SUCCESS: 1000 concurrent deposits ingested and batch-settled accurately. Final balance: %s %s",
		actualBalance.String(), targetCurrency)
}

func TestProcessDeposit_UserAndCurrencyIsolation(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	events := []*domain.DepositEvent{
		{EventID: "iso-1", UserID: 7, Currency: domain.CurrencyUSDT, Amount: decimal.RequireFromString("100.00"), CreatedAt: time.Now().UTC()},
		{EventID: "iso-2", UserID: 7, Currency: domain.CurrencyBTC, Amount: decimal.RequireFromString("0.50000000"), CreatedAt: time.Now().UTC()},
		{EventID: "iso-3", UserID: 8, Currency: domain.CurrencyUSDT, Amount: decimal.RequireFromString("300.00"), CreatedAt: time.Now().UTC()},
	}

	for _, ev := range events {
		if err := repo.ProcessDeposit(ctx, ev); err != nil {
			t.Fatalf("failed to process event %s: %v", ev.EventID, err)
		}
	}

	if _, err := repo.SettlePendingDeposits(ctx); err != nil {
		t.Fatalf("failed to settle deposits: %v", err)
	}

	u7USDT, _ := repo.GetBalance(ctx, 7, domain.CurrencyUSDT)
	u7BTC, _ := repo.GetBalance(ctx, 7, domain.CurrencyBTC)
	u8USDT, _ := repo.GetBalance(ctx, 8, domain.CurrencyUSDT)
	u8BTC, _ := repo.GetBalance(ctx, 8, domain.CurrencyBTC)

	if !u7USDT.Equal(decimal.RequireFromString("100.00")) {
		t.Errorf("user 7 USDT mismatch: got %s", u7USDT)
	}
	if !u7BTC.Equal(decimal.RequireFromString("0.50000000")) {
		t.Errorf("user 7 BTC mismatch: got %s", u7BTC)
	}
	if !u8USDT.Equal(decimal.RequireFromString("300.00")) {
		t.Errorf("user 8 USDT mismatch: got %s", u8USDT)
	}
	if !u8BTC.Equal(decimal.Zero) {
		t.Errorf("user 8 BTC expected 0, got %s", u8BTC)
	}
}

// Audit finding H3: an event_id reused with a different payload is reported as a conflict (never
// as a harmless duplicate) both against stored rows and inside one ingestion batch.
func TestProcessDeposit_ReusedEventIDWithDifferentPayload_IsConflict(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	original := &domain.DepositEvent{
		EventID:   "evt-conflict-test-001",
		UserID:    7,
		Currency:  domain.CurrencyUSDT,
		Amount:    decimal.RequireFromString("10"),
		CreatedAt: time.Now().UTC(),
	}
	if err := repo.ProcessDeposit(ctx, original); err != nil {
		t.Fatalf("first deposit: %v", err)
	}

	sameValue := *original
	sameValue.Amount = decimal.RequireFromString("10.000")
	if err := repo.ProcessDeposit(ctx, &sameValue); !errors.Is(err, domain.ErrDuplicateEvent) {
		t.Fatalf("same payload (normalized amount): expected ErrDuplicateEvent, got %v", err)
	}

	for name, mutate := range map[string]func(e *domain.DepositEvent){
		"amount":   func(e *domain.DepositEvent) { e.Amount = decimal.RequireFromString("1000") },
		"user":     func(e *domain.DepositEvent) { e.UserID = 8 },
		"currency": func(e *domain.DepositEvent) { e.Currency = domain.CurrencyBTC },
	} {
		changed := *original
		mutate(&changed)
		if err := repo.ProcessDeposit(ctx, &changed); !errors.Is(err, domain.ErrIdempotencyConflict) {
			t.Fatalf("different %s: expected ErrIdempotencyConflict, got %v", name, err)
		}
	}

	// Same event_id twice inside one batch with different amounts.
	first := &domain.DepositEvent{EventID: "evt-conflict-batch-001", UserID: 3, Currency: domain.CurrencyIRT,
		Amount: decimal.RequireFromString("5"), CreatedAt: time.Now().UTC()}
	second := *first
	second.Amount = decimal.RequireFromString("6")
	errs := make(chan error, 2)
	go func() { errs <- repo.ProcessDeposit(ctx, first) }()
	go func() { errs <- repo.ProcessDeposit(ctx, &second) }()
	results := []error{<-errs, <-errs}
	var inserted, conflicts int
	for _, err := range results {
		switch {
		case err == nil:
			inserted++
		case errors.Is(err, domain.ErrIdempotencyConflict):
			conflicts++
		default:
			t.Fatalf("unexpected result %v", err)
		}
	}
	if inserted != 1 || conflicts != 1 {
		t.Fatalf("expected exactly one insert and one conflict, got %v", results)
	}

	if _, err := repo.SettlePendingDeposits(ctx); err != nil {
		t.Fatalf("settle: %v", err)
	}
	bal, err := repo.GetBalance(ctx, 7, domain.CurrencyUSDT)
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if !bal.Equal(decimal.RequireFromString("10")) {
		t.Fatalf("only the original deposit may be credited, balance = %s", bal)
	}
}

// Audit finding H4: the reconciliation recomputes balances from settled deposits. Tampering that
// keeps balances and ledger_settled_summary consistent with each other (invisible to the old
// balances-vs-summary check) must still be detected.
func TestRunReconciliation_DetectsTamperingTheSummaryCheckMissed(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	for i, amount := range []string{"100", "50.5"} {
		ev := &domain.DepositEvent{EventID: fmt.Sprintf("evt-recon-%d", i), UserID: 4, Currency: domain.CurrencyUSDT,
			Amount: decimal.RequireFromString(amount), CreatedAt: time.Now().UTC()}
		if err := repo.ProcessDeposit(ctx, ev); err != nil {
			t.Fatalf("deposit: %v", err)
		}
	}
	if _, err := repo.SettlePendingDeposits(ctx); err != nil {
		t.Fatalf("settle: %v", err)
	}

	run, ran, err := repo.RunReconciliation(ctx, 0)
	if err != nil || !ran {
		t.Fatalf("clean reconciliation: ran=%v err=%v", ran, err)
	}
	if run.DiscrepancyCount != 0 || run.SummaryDriftCount != 0 || run.SettledDeposits < 2 {
		t.Fatalf("clean ledger must reconcile, got %+v", run)
	}

	if _, _, err := repo.RunReconciliation(ctx, time.Hour); err != nil {
		t.Fatalf("throttled reconciliation: %v", err)
	} else if _, ran, _ := repo.RunReconciliation(ctx, time.Hour); ran {
		t.Fatal("a second run inside the minimum interval must be skipped")
	}

	// Credit the wallet twice "consistently": balances and summary agree with each other.
	if _, err := repo.DB().ExecContext(ctx, `
		UPDATE balances SET balance = balance + 150.5 WHERE user_id = 4 AND currency = 'USDT';
		UPDATE ledger_settled_summary SET settled_amount = settled_amount + 150.5 WHERE user_id = 4 AND currency = 'USDT';`); err != nil {
		t.Fatalf("tamper: %v", err)
	}

	run, ran, err = repo.RunReconciliation(ctx, 0)
	if err != nil || !ran {
		t.Fatalf("reconciliation after tampering: ran=%v err=%v", ran, err)
	}
	if run.DiscrepancyCount != 1 || run.SummaryDriftCount != 1 {
		t.Fatalf("expected the double credit to be detected (1 discrepancy, 1 summary drift), got %+v", run)
	}

	var details string
	if err := repo.DB().QueryRowContext(ctx, `SELECT discrepancies::text FROM ledger_reconciliation_runs WHERE id = $1`, run.ID).Scan(&details); err != nil {
		t.Fatalf("read details: %v", err)
	}
	if !strings.Contains(details, `"difference": "150.500000000000000000"`) {
		t.Fatalf("expected the stored discrepancy to show a difference of 150.5, got %s", details)
	}
}

// Audit finding M1: deposits submitted while the repository closes return promptly with an error
// (or their real result) instead of blocking forever on a request no flusher will answer.
func TestProcessDeposit_DuringAndAfterCloseNeverHangs(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	results := make(chan error, 300)
	var started sync.WaitGroup
	for i := 0; i < 300; i++ {
		started.Add(1)
		go func(i int) {
			started.Done()
			results <- repo.ProcessDeposit(ctx, &domain.DepositEvent{
				EventID: fmt.Sprintf("evt-close-%d", i), UserID: 2, Currency: domain.CurrencyUSDT,
				Amount: decimal.RequireFromString("1"), CreatedAt: time.Now().UTC(),
			})
		}(i)
	}
	started.Wait()
	_ = repo.Close()

	deadline := time.After(15 * time.Second)
	for i := 0; i < 300; i++ {
		select {
		case err := <-results:
			if err != nil && !errors.Is(err, ErrRepositoryClosing) {
				t.Fatalf("unexpected error: %v", err)
			}
		case <-deadline:
			t.Fatalf("ProcessDeposit hung during Close (%d of 300 returned)", i)
		}
	}
	if err := repo.ProcessDeposit(ctx, &domain.DepositEvent{EventID: "evt-after-close", UserID: 2,
		Currency: domain.CurrencyUSDT, Amount: decimal.RequireFromString("1"), CreatedAt: time.Now().UTC()}); !errors.Is(err, ErrRepositoryClosing) {
		t.Fatalf("after Close: expected ErrRepositoryClosing, got %v", err)
	}
}

// Audit finding M3: one row the database rejects (check constraint) no longer fails the whole
// batch; its neighbours are stored and only the culprit gets ErrPersistenceRejected.
func TestProcessDeposit_PoisonRowIsIsolatedFromItsBatch(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	results := make(chan error, 40)
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			userID := 5
			if i == 17 {
				userID = 0 // violates CHECK (user_id > 0); bypasses domain validation on purpose
			}
			err := repo.ProcessDeposit(ctx, &domain.DepositEvent{EventID: fmt.Sprintf("evt-poison-%d", i), UserID: userID,
				Currency: domain.CurrencyUSDT, Amount: decimal.RequireFromString("1"), CreatedAt: time.Now().UTC()})
			if i == 17 {
				if !errors.Is(err, domain.ErrPersistenceRejected) {
					results <- fmt.Errorf("poison row: expected ErrPersistenceRejected, got %v", err)
				}
				return
			}
			if err != nil {
				results <- fmt.Errorf("valid row %d failed: %w", i, err)
			}
		}(i)
	}
	wg.Wait()
	close(results)
	for err := range results {
		t.Fatal(err)
	}

	var stored int
	if err := repo.DB().QueryRowContext(ctx, "SELECT count(*) FROM deposits WHERE event_id LIKE 'evt-poison-%'").Scan(&stored); err != nil {
		t.Fatalf("count: %v", err)
	}
	if stored != 39 {
		t.Fatalf("expected the 39 valid rows stored, got %d", stored)
	}
}

// While another session holds the namespaced settlement lock, a settlement run reports
// ErrSettlementInProgress instead of pretending that nothing was pending.
func TestSettlePendingDeposits_ReportsLockHeldByAnotherRun(t *testing.T) {
	repo := setupTestRepo(t)
	ctx := context.Background()

	if err := repo.ProcessDeposit(ctx, &domain.DepositEvent{EventID: "evt-lock-1", UserID: 9, Currency: domain.CurrencyIRT,
		Amount: decimal.RequireFromString("1000"), CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("deposit: %v", err)
	}

	holder, err := repo.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = holder.Close() }()
	if _, err := holder.ExecContext(ctx, "SELECT pg_advisory_lock(1163283527, 1)"); err != nil {
		t.Fatalf("take lock: %v", err)
	}

	if settled, err := repo.SettlePendingDeposits(ctx); !errors.Is(err, domain.ErrSettlementInProgress) || settled != 0 {
		t.Fatalf("expected ErrSettlementInProgress with 0 settled, got %d, %v", settled, err)
	}

	if _, err := holder.ExecContext(ctx, "SELECT pg_advisory_unlock(1163283527, 1)"); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	if settled, err := repo.SettlePendingDeposits(ctx); err != nil || settled != 1 {
		t.Fatalf("after the lock is released the deposit must settle, got %d, %v", settled, err)
	}
}
