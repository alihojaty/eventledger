-- "Recent deposits" (dashboard) filter on processed_at. A BRIN index is a few pages large, is cheap
-- to maintain on this append-mostly table (it is summarizing, so it does not block HOT updates) and
-- lets the query skip every block range outside the requested time window. A B-tree on
-- processed_at was dropped in 000002 because of its write cost on the ingestion hot path.
-- Single statement on purpose: CREATE INDEX CONCURRENTLY cannot run inside a transaction block.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deposits_processed_at_brin
    ON deposits USING brin (processed_at) WITH (pages_per_range = 32);
