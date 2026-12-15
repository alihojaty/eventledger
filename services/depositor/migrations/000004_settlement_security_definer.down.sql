ALTER FUNCTION settle_pending_deposits(INTEGER)
    SECURITY INVOKER
    RESET search_path;

GRANT EXECUTE ON FUNCTION settle_pending_deposits(INTEGER) TO PUBLIC;
