-- 1) Advisory locks move from bare bigint keys (778899 / 778900, shared with any other code using
--    advisory locks in this database) to the two-key form with an application namespace:
--    classid 1163283527 = 'EVLG', objid 1 = settlement, 2 = reconciliation. Two-key locks never
--    collide with single-bigint locks (pg_locks.objsubid differs).
-- 2) settle_pending_deposits() returns -1 (not 0) when another settlement holds the lock, so a
--    skipped run is no longer indistinguishable from "nothing to settle" and is not reported as a
--    successful settlement.
--
-- CREATE OR REPLACE keeps owner and grants; SECURITY DEFINER and search_path are restated because
-- a replaced definition does not inherit them.

CREATE OR REPLACE FUNCTION settle_pending_deposits(p_batch_limit INTEGER DEFAULT 100000)
RETURNS BIGINT
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_settled_count BIGINT := 0;
BEGIN
    IF NOT pg_try_advisory_xact_lock(1163283527, 1) THEN
        RETURN -1;
    END IF;

    IF p_batch_limit IS NULL OR p_batch_limit <= 0 THEN
        p_batch_limit := 100000;
    END IF;

    WITH claimed AS (
        SELECT ctid
        FROM deposits
        WHERE is_settled = FALSE
        LIMIT p_batch_limit
        FOR UPDATE SKIP LOCKED
    ),
    settled_rows AS (
        UPDATE deposits d
        SET is_settled = TRUE
        FROM claimed c
        WHERE d.ctid = c.ctid
        RETURNING d.user_id, d.currency, d.amount
    ),
    agg_balances AS (
        SELECT
            user_id,
            currency,
            SUM(amount) AS total_amount,
            COUNT(*)::BIGINT AS tx_count
        FROM settled_rows
        GROUP BY user_id, currency
        ORDER BY user_id ASC, currency ASC
    ),
    upserted_balances AS (
        INSERT INTO balances (user_id, currency, balance, updated_at)
        SELECT user_id, currency, total_amount, NOW()
        FROM agg_balances
        ON CONFLICT (user_id, currency)
            DO UPDATE SET
                balance = balances.balance + EXCLUDED.balance,
                updated_at = NOW()
    ),
    upserted_summary AS (
        INSERT INTO ledger_settled_summary (user_id, currency, settled_count, settled_amount)
        SELECT user_id, currency, tx_count, total_amount
        FROM agg_balances
        ON CONFLICT (user_id, currency)
            DO UPDATE SET
                settled_count  = ledger_settled_summary.settled_count + EXCLUDED.settled_count,
                settled_amount = ledger_settled_summary.settled_amount + EXCLUDED.settled_amount
    )
    SELECT COALESCE(SUM(tx_count), 0)::BIGINT
    INTO v_settled_count
    FROM agg_balances;

    RETURN v_settled_count;
END;
$$;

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
    IF NOT pg_try_advisory_xact_lock(1163283527, 2) THEN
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
