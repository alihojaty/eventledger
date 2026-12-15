-- 1) Settlement overflow (poison batch) protection.
--
-- A single deposit is validated to be < 10^18 and stored as NUMERIC(36, 18). The aggregated
-- balance / summary columns used the same NUMERIC(36, 18) type, so two large deposits for one
-- (user_id, currency) overflowed during settle_pending_deposits(): the whole settlement batch
-- rolled back and was retried with the same rows forever, halting settlement for every user.
--
-- NUMERIC(78, 18) keeps the 18-digit scale and allows 60 integer digits, i.e. more than 10^40
-- maximum-size deposits per wallet. Increasing the precision of a NUMERIC column while keeping
-- its scale is a catalog-only change on PostgreSQL 12+ (no table rewrite).
ALTER TABLE balances
    ALTER COLUMN balance TYPE NUMERIC(78, 18);

ALTER TABLE ledger_settled_summary
    ALTER COLUMN settled_amount TYPE NUMERIC(78, 18);

-- 2) Databases that already applied the original 000002 still have DEFAULT FALSE on is_settled.
-- Drop it so that any writer that does not know about two-phase settlement fails loudly instead
-- of silently producing rows that would be settled (credited) again. The depositor always
-- inserts is_settled explicitly.
ALTER TABLE deposits
    ALTER COLUMN is_settled DROP DEFAULT;
