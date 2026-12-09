CREATE OR REPLACE FUNCTION citus_internal.exchange_node_version(node_id int, citus_version int)
    RETURNS integer
    LANGUAGE C STRICT
    AS 'MODULE_PATHNAME', $$citus_internal_exchange_node_version$$;
COMMENT ON FUNCTION citus_internal.exchange_node_version(int, int)
    IS 'takes the caller node''s announced Citus version and returns this node''s loaded version; used by the maintenance daemon to exchange versions';
