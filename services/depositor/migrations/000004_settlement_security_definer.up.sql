-- Least privilege (audit finding H6): the dashboard connects with a read-only role but may
-- trigger a settlement pass. settle_pending_deposits() therefore runs with its owner's privileges
-- (deposit_app in the Swarm stack) and is callable only by its owner and deposit_dashboard.
-- A fixed search_path prevents object shadowing through the caller's search_path.
ALTER FUNCTION settle_pending_deposits(INTEGER)
    SECURITY DEFINER
    SET search_path = pg_catalog, public, pg_temp;

REVOKE ALL ON FUNCTION settle_pending_deposits(INTEGER) FROM PUBLIC;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'deposit_dashboard') THEN
        GRANT EXECUTE ON FUNCTION settle_pending_deposits(INTEGER) TO deposit_dashboard;
    END IF;
END;
$$;
