CREATE OR REPLACE FUNCTION pg_catalog.citus_minimum_cluster_version_num()
    RETURNS integer
    LANGUAGE C STRICT
    AS 'MODULE_PATHNAME', $$citus_minimum_cluster_version_num$$;
COMMENT ON FUNCTION pg_catalog.citus_minimum_cluster_version_num()
    IS 'returns the smallest loaded Citus version among the active nodes that the queries of the connection read from (the primary nodes, or with citus.use_secondary_nodes = always the secondary nodes of citus.cluster_name) as an integer (major*10000 + minor*100 + patch), or NULL if the version of any of them is not known';
