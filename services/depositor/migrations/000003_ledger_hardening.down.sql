-- Restores the previous column types. This fails (on purpose) if any balance or summary value no
-- longer fits into NUMERIC(36, 18); data is never truncated silently.
ALTER TABLE deposits
    ALTER COLUMN is_settled SET DEFAULT FALSE;

ALTER TABLE ledger_settled_summary
    ALTER COLUMN settled_amount TYPE NUMERIC(36, 18);

ALTER TABLE balances
    ALTER COLUMN balance TYPE NUMERIC(36, 18);
