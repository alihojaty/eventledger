package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/dbx"
	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
)

const (
	maxBatchSize         = 256
	batchWaitDelay       = 2 * time.Millisecond
	batchFlushers        = 4
	batchQueryTimeout    = 10 * time.Second
	settlementBatchLimit = int64(100_000)
	// settlementMinBatch is the smallest batch the adaptive settlement shrinks to after timeouts.
	settlementMinBatch     = int64(1_000)
	settlementQueryTimeout = 15 * time.Second
)

type DepositRepository interface {
	ProcessDeposit(ctx context.Context, event *domain.DepositEvent) error
	GetBalance(ctx context.Context, userID int, currency string) (decimal.Decimal, error)
	Close() error
}

// BatchMetricsObserver records SQL UNNEST batch size, duration, and errors in Prometheus.
type BatchMetricsObserver interface {
	RecordIngestBatch(size int, duration time.Duration, failed bool)
}

type batchRequest struct {
	ctx   context.Context
	event *domain.DepositEvent
	errCh chan error
}

type flusherWorkspace struct {
	activeBatch      []*batchRequest
	uniqueEventIDs   []string
	userIDs          []int64
	currencies       []string
	amounts          []string
	createdAts       []time.Time
	duplicateInBatch []bool
	seenInBatch      map[string]int
	insertedSet      map[string]struct{}
	// conflictInBatch holds batch indexes whose event_id repeats an earlier entry of the same batch
	// with a different payload; conflictingIDs holds event_ids already stored with another payload.
	conflictInBatch map[int]struct{}
	conflictingIDs  map[string]struct{}
}

func newFlusherWorkspace() *flusherWorkspace {
	return &flusherWorkspace{
		activeBatch:      make([]*batchRequest, 0, maxBatchSize),
		uniqueEventIDs:   make([]string, 0, maxBatchSize),
		userIDs:          make([]int64, 0, maxBatchSize),
		currencies:       make([]string, 0, maxBatchSize),
		amounts:          make([]string, 0, maxBatchSize),
		createdAts:       make([]time.Time, 0, maxBatchSize),
		duplicateInBatch: make([]bool, 0, maxBatchSize),
		seenInBatch:      make(map[string]int, maxBatchSize),
		insertedSet:      make(map[string]struct{}, maxBatchSize),
		conflictInBatch:  make(map[int]struct{}),
		conflictingIDs:   make(map[string]struct{}),
	}
}

func samePayload(a, b *domain.DepositEvent) bool {
	return a.UserID == b.UserID && a.Currency == b.Currency && a.Amount.Equal(b.Amount)
}

func (w *flusherWorkspace) reset() {
	clear(w.activeBatch)
	w.activeBatch = w.activeBatch[:0]
	w.uniqueEventIDs = w.uniqueEventIDs[:0]
	w.userIDs = w.userIDs[:0]
	w.currencies = w.currencies[:0]
	w.amounts = w.amounts[:0]
	w.createdAts = w.createdAts[:0]
	w.duplicateInBatch = w.duplicateInBatch[:0]
	clear(w.seenInBatch)
	clear(w.insertedSet)
	clear(w.conflictInBatch)
	clear(w.conflictingIDs)
}

type PostgresRepository struct {
	db            *sql.DB
	logger        *zap.Logger
	batchObserver BatchMetricsObserver
	batchCh       chan *batchRequest
	collectMu     sync.Mutex
	stopCh        chan struct{}
	stopOnce      sync.Once
	wg            sync.WaitGroup
	// flushersDone is closed once every flusher goroutine has exited; requests still queued then
	// can no longer be answered and must not wait forever.
	flushersDone chan struct{}
	// settleLimit is the current adaptive settlement batch size.
	settleLimit atomic.Int64
}

// ErrRepositoryClosing is returned for deposits submitted while (or after) the repository closes.
var ErrRepositoryClosing = errors.New("repository is closing")

// NewPostgresRepository connects to PostgreSQL and applies database migrations exclusively via golang-migrate.
func NewPostgresRepository(
	ctx context.Context,
	databaseURL, migrationsPath string,
	logger *zap.Logger,
	observers ...BatchMetricsObserver,
) (*PostgresRepository, error) {
	db, err := dbx.ConnectAndMigrate(ctx, databaseURL, migrationsPath, logger)
	if err != nil {
		return nil, err
	}

	var obs BatchMetricsObserver
	if len(observers) > 0 {
		obs = observers[0]
	}

	r := &PostgresRepository{
		db:            db,
		logger:        logger,
		batchObserver: obs,
		batchCh:       make(chan *batchRequest, 4096),
		stopCh:        make(chan struct{}),
		flushersDone:  make(chan struct{}),
	}
	for i := 0; i < batchFlushers; i++ {
		r.wg.Add(1)
		go r.batchFlusherLoop()
	}
	go func() {
		r.wg.Wait()
		close(r.flushersDone)
	}()
	return r, nil
}

func (r *PostgresRepository) SetBatchObserver(obs BatchMetricsObserver) {
	r.batchObserver = obs
}

func (r *PostgresRepository) ProcessDeposit(ctx context.Context, event *domain.DepositEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-r.stopCh:
		return ErrRepositoryClosing
	default:
	}

	req := &batchRequest{
		ctx:   ctx,
		event: event,
		errCh: make(chan error, 1),
	}

	select {
	case r.batchCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrRepositoryClosing
	}

	select {
	case err := <-req.errCh:
		return err
	case <-r.flushersDone:
		// The last flusher may have answered just before exiting.
		select {
		case err := <-req.errCh:
			return err
		default:
			return ErrRepositoryClosing
		}
	}
}

// collectNextBatch serializes the batch-gathering window across flusher goroutines so one
// flusher packs up to 256 items into a single dense SQL query instead of 4 flushers
// splitting incoming requests into tiny fragments.
func (r *PostgresRepository) collectNextBatch(batch []*batchRequest, timer *time.Timer) ([]*batchRequest, bool) {
	r.collectMu.Lock()
	defer r.collectMu.Unlock()

	select {
	case <-r.stopCh:
		for len(batch) < maxBatchSize {
			select {
			case req := <-r.batchCh:
				batch = append(batch, req)
			default:
				return batch, false
			}
		}
		return batch, true
	case first := <-r.batchCh:
		batch = append(batch[:0], first)
	}

drainFast:
	for len(batch) < maxBatchSize {
		select {
		case next := <-r.batchCh:
			batch = append(batch, next)
		default:
			break drainFast
		}
	}

	if len(batch) < 128 {
		timer.Reset(batchWaitDelay)
	waitMore:
		for len(batch) < maxBatchSize {
			select {
			case next := <-r.batchCh:
				batch = append(batch, next)
			case <-timer.C:
				break waitMore
			case <-r.stopCh:
				break waitMore
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	return batch, true
}

func (r *PostgresRepository) batchFlusherLoop() {
	defer r.wg.Done()

	ws := newFlusherWorkspace()
	batch := make([]*batchRequest, 0, maxBatchSize)
	timer := time.NewTimer(batchWaitDelay)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	for {
		var keepRunning bool
		batch, keepRunning = r.collectNextBatch(batch, timer)
		if len(batch) > 0 {
			r.executeBatch(batch, ws)
			clear(batch)
			batch = batch[:0]
		}
		if !keepRunning {
			return
		}
	}
}

func newBatchQueryContext(activeBatch []*batchRequest, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	doneCh := make(chan struct{})
	exitedCh := make(chan struct{})

	go func() {
		defer close(exitedCh)
		for _, req := range activeBatch {
			if req.ctx == nil {
				return
			}
			select {
			case <-req.ctx.Done():
			case <-doneCh:
				return
			case <-ctx.Done():
				return
			}
		}
		cancel()
	}()

	return ctx, func() {
		close(doneCh)
		cancel()
		<-exitedCh
	}
}

func (r *PostgresRepository) executeBatch(batch []*batchRequest, ws *flusherWorkspace) {
	if len(batch) == 0 {
		return
	}

	ws.reset()

	for _, req := range batch {
		if req.ctx != nil && req.ctx.Err() != nil {
			req.errCh <- req.ctx.Err()
			continue
		}
		ws.activeBatch = append(ws.activeBatch, req)
	}

	n := len(ws.activeBatch)
	if n == 0 {
		return
	}

	for i, req := range ws.activeBatch {
		ev := req.event
		if first, exists := ws.seenInBatch[ev.EventID]; exists {
			ws.duplicateInBatch = append(ws.duplicateInBatch, true)
			if !samePayload(ws.activeBatch[first].event, ev) {
				ws.conflictInBatch[i] = struct{}{}
			}
			continue
		}
		ws.seenInBatch[ev.EventID] = i
		ws.duplicateInBatch = append(ws.duplicateInBatch, false)
		ws.uniqueEventIDs = append(ws.uniqueEventIDs, ev.EventID)
		ws.userIDs = append(ws.userIDs, int64(ev.UserID))
		ws.currencies = append(ws.currencies, ev.Currency)
		ws.amounts = append(ws.amounts, ev.Amount.String())
		ws.createdAts = append(ws.createdAts, ev.CreatedAt)
	}

	const insertDepositsQuery = `
		INSERT INTO deposits (event_id, user_id, currency, amount, is_settled, created_at)
		SELECT
			UNNEST($1::text[]),
			UNNEST($2::int8[])::int4,
			UNNEST($3::text[]),
			UNNEST($4::text[])::numeric(36, 18),
			FALSE,
			UNNEST($5::timestamptz[])
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id
	`

	ctx, cancel := newBatchQueryContext(ws.activeBatch, batchQueryTimeout)
	defer cancel()

	start := time.Now()
	rows, err := r.db.QueryContext(
		ctx,
		insertDepositsQuery,
		ws.uniqueEventIDs,
		ws.userIDs,
		ws.currencies,
		ws.amounts,
		ws.createdAts,
	)
	if err != nil {
		if r.batchObserver != nil {
			r.batchObserver.RecordIngestBatch(n, time.Since(start), true)
		}
		if isPermanentDataError(err) {
			r.isolateRejectedRows(ws, err)
			return
		}
		for _, req := range ws.activeBatch {
			req.errCh <- fmt.Errorf("failed to execute deposit ingestion batch: %w", err)
		}
		return
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			if r.batchObserver != nil {
				r.batchObserver.RecordIngestBatch(n, time.Since(start), true)
			}
			for _, req := range ws.activeBatch {
				req.errCh <- fmt.Errorf("failed to scan inserted event_id: %w", scanErr)
			}
			return
		}
		ws.insertedSet[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		if r.batchObserver != nil {
			r.batchObserver.RecordIngestBatch(n, time.Since(start), true)
		}
		for _, req := range ws.activeBatch {
			req.errCh <- fmt.Errorf("error reading deposit ingestion result: %w", err)
		}
		return
	}

	_ = rows.Close()

	// Rows that hit ON CONFLICT were stored earlier. Compare their payload with the stored row in a
	// separate statement (fresh snapshot): a reused event_id with another user/currency/amount is a
	// conflict that must be quarantined, not acknowledged as a harmless duplicate.
	if len(ws.insertedSet) < len(ws.uniqueEventIDs) {
		if err := r.findConflictingEvents(ctx, ws); err != nil {
			if r.batchObserver != nil {
				r.batchObserver.RecordIngestBatch(n, time.Since(start), true)
			}
			for i, req := range ws.activeBatch {
				if _, inserted := ws.insertedSet[req.event.EventID]; inserted && !ws.duplicateInBatch[i] {
					// Committed: the event is durable; a redelivery will be recognized as a duplicate.
					req.errCh <- nil
					continue
				}
				req.errCh <- fmt.Errorf("failed to verify duplicate deposit payloads: %w", err)
			}
			return
		}
	}

	if r.batchObserver != nil {
		r.batchObserver.RecordIngestBatch(n, time.Since(start), false)
	}

	for i, req := range ws.activeBatch {
		if ws.duplicateInBatch[i] {
			if _, conflict := ws.conflictInBatch[i]; conflict {
				req.errCh <- domain.ErrIdempotencyConflict
			} else {
				req.errCh <- domain.ErrDuplicateEvent
			}
			continue
		}
		if _, inserted := ws.insertedSet[req.event.EventID]; inserted {
			req.errCh <- nil
		} else if _, conflict := ws.conflictingIDs[req.event.EventID]; conflict {
			req.errCh <- domain.ErrIdempotencyConflict
		} else {
			req.errCh <- domain.ErrDuplicateEvent
		}
	}
}

// isPermanentDataError reports database errors that retrying cannot fix: data exceptions
// (SQLSTATE class 22) and integrity constraint violations (class 23).
func isPermanentDataError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || len(pgErr.Code) < 2 {
		return false
	}
	switch pgErr.Code[:2] {
	case "22", "23":
		return true
	default:
		return false
	}
}

// isolateRejectedRows handles a batch that failed with a permanent data error. One bad row must not
// fail its 255 neighbours forever (they would be redelivered and re-batched with it again), so the
// rows are retried one by one: valid rows are stored, the culprit gets ErrPersistenceRejected.
func (r *PostgresRepository) isolateRejectedRows(ws *flusherWorkspace, batchErr error) {
	if len(ws.activeBatch) == 1 {
		ws.activeBatch[0].errCh <- fmt.Errorf("%w: %v", domain.ErrPersistenceRejected, batchErr)
		return
	}
	r.logger.Warn("Ingestion batch rejected by a data error; retrying its rows individually",
		zap.Int("batch_size", len(ws.activeBatch)),
		zap.Error(batchErr),
	)
	requests := append([]*batchRequest(nil), ws.activeBatch...)
	single := newFlusherWorkspace()
	for _, req := range requests {
		r.executeBatch([]*batchRequest{req}, single)
	}
}

// findConflictingEvents records in ws.conflictingIDs every non-inserted event whose stored row has a
// different user_id, currency or amount than the incoming event.
func (r *PostgresRepository) findConflictingEvents(ctx context.Context, ws *flusherWorkspace) error {
	var ids, currencies, amounts []string
	var userIDs []int64
	for i, id := range ws.uniqueEventIDs {
		if _, inserted := ws.insertedSet[id]; inserted {
			continue
		}
		ids = append(ids, id)
		userIDs = append(userIDs, ws.userIDs[i])
		currencies = append(currencies, ws.currencies[i])
		amounts = append(amounts, ws.amounts[i])
	}

	const conflictQuery = `
		SELECT d.event_id
		FROM UNNEST($1::text[], $2::int8[], $3::text[], $4::text[]) AS i(event_id, user_id, currency, amount)
		JOIN deposits d ON d.event_id = i.event_id
		WHERE d.user_id <> i.user_id
		   OR d.currency <> i.currency
		   OR d.amount <> i.amount::numeric(36, 18)
	`
	rows, err := r.db.QueryContext(ctx, conflictQuery, ids, userIDs, currencies, amounts)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ws.conflictingIDs[id] = struct{}{}
	}
	return rows.Err()
}

// SettlePendingDeposits settles every pending deposit in batches. The batch size adapts: a batch
// that times out is retried at half the size (down to settlementMinBatch), so a large backlog on a
// slow disk cannot make every cycle time out and roll back forever.
func (r *PostgresRepository) SettlePendingDeposits(ctx context.Context) (int64, error) {
	return settleAdaptively(ctx, &r.settleLimit, r.settleOnce, r.logger)
}

func (r *PostgresRepository) settleOnce(ctx context.Context, limit int64) (int64, error) {
	qCtx, cancel := context.WithTimeout(ctx, settlementQueryTimeout)
	defer cancel()
	var settled int64
	err := r.db.QueryRowContext(qCtx, "SELECT settle_pending_deposits($1)", limit).Scan(&settled)
	return settled, err
}

func isQueryTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014" // query_canceled (statement timeout)
}

// settleAdaptively drives settle(limit) until the backlog is drained, halving the limit on
// timeouts and growing it back (doubling, up to settlementBatchLimit) once a pass drains the backlog.
func settleAdaptively(
	ctx context.Context,
	limit *atomic.Int64,
	settle func(ctx context.Context, limit int64) (int64, error),
	logger *zap.Logger,
) (int64, error) {
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		current := limit.Load()
		if current <= 0 {
			current = settlementBatchLimit
			limit.Store(current)
		}

		settled, err := settle(ctx, current)
		if err != nil {
			if isQueryTimeout(err) && ctx.Err() == nil && current > settlementMinBatch {
				next := max(current/2, settlementMinBatch)
				limit.Store(next)
				logger.Warn("Settlement batch timed out and was rolled back; retrying with a smaller batch",
					zap.Int64("batch_limit", current),
					zap.Int64("next_batch_limit", next),
				)
				continue
			}
			return total, fmt.Errorf("failed to execute settle_pending_deposits PL/pgSQL function: %w", err)
		}

		if settled < 0 {
			// settle_pending_deposits() returns -1 when another replica holds the lock.
			return total, domain.ErrSettlementInProgress
		}
		total += settled
		if settled < current {
			if current < settlementBatchLimit {
				limit.Store(min(current*2, settlementBatchLimit))
			}
			return total, nil
		}
	}
}

func (r *PostgresRepository) GetBalance(ctx context.Context, userID int, currency string) (decimal.Decimal, error) {
	const query = `
		SELECT balance
		FROM balances
		WHERE user_id = $1 AND currency = $2
	`

	var balance decimal.Decimal
	err := r.db.QueryRowContext(ctx, query, userID, currency).Scan(&balance)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, nil
		}
		return decimal.Zero, fmt.Errorf("failed to query balance: %w", err)
	}

	return balance, nil
}

func (r *PostgresRepository) DB() *sql.DB {
	return r.db
}

func (r *PostgresRepository) Close() error {
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
	r.wg.Wait()

	if r.db != nil {
		err := r.db.Close()
		r.logger.Info("Database connection closed")
		return err
	}
	return nil
}

type UserBalanceRow struct {
	UserID    int    `json:"user_id"`
	USDT      string `json:"usdt"`
	BTC       string `json:"btc"`
	IRT       string `json:"irt"`
	UpdatedAt string `json:"updated_at"`
}

func (r *PostgresRepository) GetAllUserBalances(ctx context.Context) ([]UserBalanceRow, error) {
	const query = `
		SELECT 
			user_id,
			COALESCE(MAX(CASE WHEN currency = 'USDT' THEN balance END), 0)::TEXT AS usdt,
			COALESCE(MAX(CASE WHEN currency = 'BTC'  THEN balance END), 0)::TEXT AS btc,
			COALESCE(MAX(CASE WHEN currency = 'IRT'  THEN balance END), 0)::TEXT AS irt,
			TO_CHAR(MAX(updated_at), 'HH24:MI:SS') AS last_update
		FROM balances
		GROUP BY user_id
		ORDER BY user_id ASC
	`

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var result []UserBalanceRow
	for rows.Next() {
		var item UserBalanceRow
		if err := rows.Scan(&item.UserID, &item.USDT, &item.BTC, &item.IRT, &item.UpdatedAt); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

type ProcessedDepositItem struct {
	OrderNum    int    `json:"order_num"`
	EventID     string `json:"event_id"`
	UserID      int    `json:"user_id"`
	Currency    string `json:"currency"`
	Amount      string `json:"amount"`
	ProcessedAt string `json:"processed_at"`
}

func (r *PostgresRepository) GetTotalProcessedCount(ctx context.Context) (uint64, error) {
	const fastCountQuery = `
		SELECT (
			COALESCE((SELECT SUM(settled_count) FROM ledger_settled_summary), 0) +
			COALESCE((SELECT COUNT(*) FROM deposits WHERE is_settled = FALSE), 0)
		)::BIGINT
	`
	var count uint64
	err := r.db.QueryRowContext(ctx, fastCountQuery).Scan(&count)
	return count, err
}

func (r *PostgresRepository) GetRecentProcessedDeposits(ctx context.Context, limit int) ([]ProcessedDepositItem, error) {
	const query = `
		WITH recent AS (
			SELECT
				event_id,
				user_id,
				currency,
				TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM amount::TEXT)) AS amount,
				TO_CHAR(processed_at, 'HH24:MI:SS.MS') AS processed_at,
				processed_at AS raw_processed_at
			FROM deposits
			-- Recent by time (event_id is a random key); the BRIN index bounds the scan.
			WHERE processed_at > now() - INTERVAL '1 day'
			ORDER BY processed_at DESC, event_id DESC
			LIMIT $1
		)
		SELECT
			ROW_NUMBER() OVER (ORDER BY raw_processed_at DESC, event_id DESC)::INT AS order_num,
			event_id,
			user_id,
			currency,
			amount,
			processed_at
		FROM recent
		ORDER BY order_num ASC
	`

	rows, err := r.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var items []ProcessedDepositItem
	for rows.Next() {
		var item ProcessedDepositItem
		if err := rows.Scan(&item.OrderNum, &item.EventID, &item.UserID, &item.Currency, &item.Amount, &item.ProcessedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// ReconciliationRun is one row of ledger_reconciliation_runs.
type ReconciliationRun struct {
	ID                int64
	CheckedAt         time.Time
	WalletsChecked    int
	SettledDeposits   int64
	DiscrepancyCount  int
	SummaryDriftCount int
	Duration          time.Duration
}

// RunReconciliation recomputes every wallet from settled deposits and stores the result. ran is false
// when another replica holds the reconciliation lock or a run newer than minInterval exists.
func (r *PostgresRepository) RunReconciliation(ctx context.Context, minInterval time.Duration) (run ReconciliationRun, ran bool, err error) {
	const query = `
		SELECT id, checked_at, wallets_checked, settled_deposits, discrepancy_count, summary_drift_count, duration_ms
		FROM run_ledger_reconciliation(make_interval(secs => $1), 1000)
	`
	var durationMs int64
	err = r.db.QueryRowContext(ctx, query, minInterval.Seconds()).Scan(
		&run.ID, &run.CheckedAt, &run.WalletsChecked, &run.SettledDeposits,
		&run.DiscrepancyCount, &run.SummaryDriftCount, &durationMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ReconciliationRun{}, false, nil
	}
	if err != nil {
		return ReconciliationRun{}, false, fmt.Errorf("failed to run ledger reconciliation: %w", err)
	}
	run.Duration = time.Duration(durationMs) * time.Millisecond
	return run, true, nil
}

// ReconcileLedger compares balances with the source of truth, SUM(amount) of settled deposits.
func (r *PostgresRepository) ReconcileLedger(ctx context.Context) ([]domain.LedgerDiscrepancy, error) {
	const query = `
		WITH expected AS (
			SELECT
				user_id,
				currency,
				SUM(amount) AS expected_amount
			FROM deposits
			WHERE is_settled
			GROUP BY user_id, currency
		)
		SELECT
			COALESCE(e.user_id, b.user_id) AS user_id,
			COALESCE(e.currency, b.currency) AS currency,
			COALESCE(e.expected_amount, 0) AS expected_balance,
			COALESCE(b.balance, 0) AS actual_balance,
			(COALESCE(b.balance, 0) - COALESCE(e.expected_amount, 0)) AS difference
		FROM expected e
		FULL OUTER JOIN balances b
			ON b.user_id = e.user_id
		   AND b.currency = e.currency
		WHERE
			COALESCE(e.expected_amount, 0)
			IS DISTINCT FROM
			COALESCE(b.balance, 0)
		ORDER BY user_id ASC, currency ASC
	`

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to execute ledger reconciliation query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var discrepancies []domain.LedgerDiscrepancy
	for rows.Next() {
		var d domain.LedgerDiscrepancy
		if err := rows.Scan(
			&d.UserID,
			&d.Currency,
			&d.ExpectedBalance,
			&d.ActualBalance,
			&d.Difference,
		); err != nil {
			return nil, fmt.Errorf("failed to scan ledger discrepancy row: %w", err)
		}
		discrepancies = append(discrepancies, d)
	}

	return discrepancies, rows.Err()
}
