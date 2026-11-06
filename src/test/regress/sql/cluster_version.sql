--
-- CLUSTER_VERSION
--
-- Tests citus_version_num(), citus_minimum_cluster_version(), and the
-- node-local version map that the maintenance daemons fill by calling
-- citus_internal.exchange_node_version() on each other.
--
-- citus_minimum_cluster_version() is compared with the local version, so this
-- test only passes when all nodes run the same build; it cannot run in N-1
-- setups.
--

-- citus_version_num() encodes the version of the loaded library
SELECT citus_version_num() / 10000 = substring(citus_version() from 'Citus (\d+)\.')::int AS major_matches,
       citus_version_num() / 100 % 100 = substring(citus_version() from 'Citus \d+\.(\d+)')::int AS minor_matches;

SELECT format('%s.%s.%s', citus_version_num() / 10000, citus_version_num() / 100 % 100,
              citus_version_num() % 100) AS local_version \gset

SELECT nodeid AS worker_1_id FROM pg_dist_node WHERE nodeport = :worker_1_port \gset

-- waits until the maintenance daemon has learned the versions of all active primaries
\set wait_until_versions_known 'DO $$ BEGIN FOR i IN 1 .. 1800 LOOP EXIT WHEN citus_minimum_cluster_version() IS NOT NULL; PERFORM pg_sleep(0.1); END LOOP; END $$;'

:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS coordinator_knows_all;
\c - - - :worker_1_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_1_knows_all;
\c - - - :worker_2_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_2_knows_all;
\c - - - :master_port

-- a peer that reports an older version lowers the minimum; the exchange returns
-- the version of the node it runs on
SELECT citus_internal.exchange_node_version(:worker_1_id, 140003) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version();
SELECT citus_internal.exchange_node_version(:worker_1_id, citus_version_num()) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() = :'local_version' AS restored;

-- senders that are not in pg_dist_node are not recorded
SELECT citus_internal.exchange_node_version(0, 10000) = citus_version_num() AS returns_local_version;
SELECT citus_internal.exchange_node_version(999999, 10000) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() = :'local_version' AS unchanged;

-- versions are tracked per endpoint: after a node moves to an endpoint whose
-- version is not known, the minimum is unknown rather than taken from the old
-- endpoint
SELECT citus_update_node(:worker_1_id, 'localhost', 9999);
SELECT citus_minimum_cluster_version() IS NULL AS unknown_after_move;

-- once the node is back, its version is known again
SELECT citus_update_node(:worker_1_id, 'localhost', :worker_1_port);
SELECT public.wait_until_metadata_sync(30000);
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS coordinator_knows_all;
\c - - - :worker_2_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_2_knows_all;
\c - - - :master_port

-- known peers are rechecked periodically, which corrects a version that went
-- stale without the peer restarting or changing its endpoint
ALTER SYSTEM SET citus.cluster_version_recheck_interval TO '1s';
SELECT pg_reload_conf();
SELECT citus_internal.exchange_node_version(:worker_1_id, 140003) = citus_version_num() AS returns_local_version;
DO $$ BEGIN FOR i IN 1 .. 1800 LOOP EXIT WHEN citus_minimum_cluster_version() IS DISTINCT FROM '14.0.3'; PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT citus_minimum_cluster_version() = :'local_version' AS corrected_by_recheck;
ALTER SYSTEM RESET citus.cluster_version_recheck_interval;
SELECT pg_reload_conf();
