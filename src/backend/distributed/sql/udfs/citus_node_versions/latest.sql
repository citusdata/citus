CREATE OR REPLACE FUNCTION pg_catalog.citus_node_versions(
    OUT nodename text,
    OUT nodeport int,
    OUT citus_version text,
    OUT citus_version_num int,
    OUT last_confirmed timestamptz)
    RETURNS SETOF record
    LANGUAGE C STRICT
    AS 'MODULE_PATHNAME', $$citus_node_versions$$;
COMMENT ON FUNCTION pg_catalog.citus_node_versions()
    IS 'lists the active nodes that the queries of the connection read from, which citus_minimum_cluster_version() covers, with the loaded Citus version that this node knows for each (NULL if it is not known, which makes citus_minimum_cluster_version() return NULL) and when it was last confirmed';
