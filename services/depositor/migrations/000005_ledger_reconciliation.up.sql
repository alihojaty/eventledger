-- Independent ledger reconciliation (audit finding H4).
--
-- The previous checks compared `balances` with `ledger_settled_summary`. Both tables are written
-- by the same statement of settle_pending_deposits(), so that comparison could never detect a
-- settlement bug. This reconciliation recomputes every wallet from the source of truth
-- (SUM(deposits.amount) WHERE is_settled) and compares it with `balances` and with the summary.
--
-- It runs as ONE statement, i.e. on one consistent snapshot. Settlement updates deposits and
-- balances atomically, so in any snapshot every wallet must match exactly.

CREATE TABLE IF NOT EXISTS ledger_reconciliation_runs (
    id                  BIGSERIAL PRIMARY KEY,
    checked_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    wallets_checked     INTEGER     NOT NULL,
    settled_deposits    BIGINT      NOT NULL,
    discrepancy_count   INTEGER     NOT NULL,
    summary_drift_count INTEGER     NOT NULL,
    duration_ms         INTEGER     NOT NULL,
    discrepancies       JSONB       NOT NULL DEFAULT '[]'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_ledger_reconciliation_runs_checked_at
    ON ledger_reconciliation_runs (checked_at DESC);

-- Returns the new run, or no row when another reconciliation holds the lock or the latest run is
-- younger than p_min_interval (several depositor replicas call this on their own timers).
CREATE OR REPLACE FUNCTION run_ledger_reconciliation(
    p_min_interval INTERVAL DEFAULT INTERVAL '1 minute',
    p_keep_runs    INTEGER  DEFAULT 1000
)
RETURNS SETOF ledger_reconciliation_runs
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_run ledger_reconciliation_runs;
BEGIN
    IF NOT pg_try_advisory_xact_lock(778900) THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM ledger_reconciliation_runs WHERE checked_at > now() - p_min_interval) THEN
        RETURN;
    END IF;

    WITH expected AS (
        SELECT user_id, currency, SUM(amount) AS amount, COUNT(*)::BIGINT AS tx_count
        FROM deposits
        WHERE is_settled
        GROUP BY user_id, currency
    ),
    wallets AS (
        SELECT user_id, currency FROM expected
        UNION
        SELECT user_id, currency FROM balances
        UNION
        SELECT user_id, currency FROM ledger_settled_summary
    ),
    compared AS (
        SELECT
            w.user_id,
            w.currency,
            COALESCE(e.amount, 0)          AS expected_amount,
            COALESCE(e.tx_count, 0)        AS expected_count,
            COALESCE(b.balance, 0)         AS actual_balance,
            COALESCE(s.settled_amount, 0)  AS summary_amount,
            COALESCE(s.settled_count, 0)   AS summary_count
        FROM wallets w
        LEFT JOIN expected e               ON e.user_id = w.user_id AND e.currency = w.currency
        LEFT JOIN balances b               ON b.user_id = w.user_id AND b.currency = w.currency
        LEFT JOIN ledger_settled_summary s ON s.user_id = w.user_id AND s.currency = w.currency
    )
    INSERT INTO ledger_reconciliation_runs
        (wallets_checked, settled_deposits, discrepancy_count, summary_drift_count, duration_ms, discrepancies)
    SELECT
        COUNT(*)::INTEGER,
        COALESCE(SUM(expected_count), 0)::BIGINT,
        COUNT(*) FILTER (WHERE expected_amount <> actual_balance)::INTEGER,
        COUNT(*) FILTER (WHERE summary_amount <> expected_amount OR summary_count <> expected_count)::INTEGER,
        (EXTRACT(EPOCH FROM clock_timestamp() - statement_timestamp()) * 1000)::INTEGER,
        COALESCE(
            jsonb_agg(jsonb_build_object(
                'user_id', user_id,
                'currency', currency,
                'expected_balance', expected_amount::TEXT,
                'actual_balance', actual_balance::TEXT,
                'difference', (actual_balance - expected_amount)::TEXT
            ) ORDER BY user_id, currency) FILTER (WHERE expected_amount <> actual_balance),
            '[]'::jsonb
        )
    FROM compared
    RETURNING * INTO v_run;

    DELETE FROM ledger_reconciliation_runs WHERE id <= v_run.id - GREATEST(p_keep_runs, 1);

    RETURN NEXT v_run;
END;
$$;

REVOKE ALL ON FUNCTION run_ledger_reconciliation(INTERVAL, INTEGER) FROM PUBLIC;
