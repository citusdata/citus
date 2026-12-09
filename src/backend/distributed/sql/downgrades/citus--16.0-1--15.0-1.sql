-- citus--16.0-1--15.0-1
-- downgrade version to 15.0-1

-- per-node Citus version tracking
DROP FUNCTION IF EXISTS citus_internal.exchange_node_version(int, int);
DROP FUNCTION IF EXISTS pg_catalog.citus_node_versions();
DROP FUNCTION IF EXISTS pg_catalog.citus_minimum_cluster_version_num();
DROP FUNCTION IF EXISTS pg_catalog.citus_minimum_cluster_version();
DROP FUNCTION IF EXISTS pg_catalog.citus_version_num();
