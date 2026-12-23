--
-- CLUSTER_VERSION
--
-- Tests citus_version_num(), citus_minimum_cluster_version(),
-- citus_minimum_cluster_version_num(), citus_node_versions(), and the
-- node-local version map that the maintenance daemons fill by calling
-- citus_internal.exchange_node_version() on each other.
--
-- citus_minimum_cluster_version() is compared with the local version, so this
-- test only passes when all nodes run the same build; it cannot run in N-1
-- setups.
--

-- The checks below list the coordinator among the nodes. Earlier tests leave it
-- in the metadata, except on PostgreSQL 19, where pg19 removes it at its end, so
-- add it here. citus_add_node() returns the existing node if it is already
-- there, and only logs a notice where it adds it, which is hidden.
SET client_min_messages TO WARNING;
SELECT 1 FROM citus_add_node('localhost', :master_port, groupid => 0);
RESET client_min_messages;

-- citus_version_num() encodes the version of the loaded library
SELECT citus_version_num() / 10000 = substring(citus_version() from 'Citus (\d+)\.')::int AS major_matches,
       citus_version_num() / 100 % 100 = substring(citus_version() from 'Citus \d+\.(\d+)')::int AS minor_matches;

SELECT format('%s.%s.%s', citus_version_num() / 10000, citus_version_num() / 100 % 100,
              citus_version_num() % 100) AS local_version \gset

SELECT nodeid AS worker_1_id FROM pg_dist_node WHERE nodeport = :worker_1_port \gset

-- waits until the maintenance daemon has learned the versions of all active primaries
\set wait_until_versions_known 'DO $$ BEGIN FOR i IN 1 .. 1800 LOOP EXIT WHEN citus_minimum_cluster_version() IS NOT NULL; PERFORM pg_sleep(0.1); END LOOP; END $$;'

:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS coordinator_knows_all,
       citus_minimum_cluster_version_num() = citus_version_num() AS num_matches;

-- citus_node_versions() lists the nodes that citus_minimum_cluster_version()
-- covers, with the version that this node knows for each and when it was last
-- confirmed; the local node reports its own version, which needs no confirmation
SELECT nodeport = :master_port AS local_node,
       citus_version = :'local_version' AS version_matches,
       citus_version_num = citus_version_num() AS num_matches,
       last_confirmed IS NOT NULL AS confirmed
FROM citus_node_versions() ORDER BY nodeport;
\c - - - :worker_1_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_1_knows_all;
\c - - - :worker_2_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_2_knows_all;
\c - - - :master_port

-- test helpers: node_version_map() lists the entries of the node-local version
-- map, of all databases, set_node_citus_version() records a version for an
-- endpoint as if this node had looked it up there, and
-- cluster_version_at_least() returns what CitusClusterVersionAtLeast(), which
-- C code uses to check a required version, returns
CREATE FUNCTION node_version_map(OUT database_oid oid, OUT node_name text, OUT node_port int,
                                 OUT citus_version int, OUT recorded_at timestamptz)
    RETURNS SETOF record
    LANGUAGE C STRICT
    AS 'citus', $$node_version_map$$;
CREATE FUNCTION set_node_citus_version(node_name text, node_port int, citus_version int)
    RETURNS void
    LANGUAGE C STRICT
    AS 'citus', $$set_node_citus_version$$;
CREATE FUNCTION cluster_version_at_least(version_num int)
    RETURNS bool
    LANGUAGE C STRICT
    AS 'citus', $$cluster_version_at_least$$;

-- a peer with an older version lowers the minimum
SELECT set_node_citus_version('localhost', :worker_1_port, 140003);
SELECT citus_minimum_cluster_version(), citus_minimum_cluster_version_num();
SELECT citus_version, citus_version_num FROM citus_node_versions()
WHERE nodeport = :worker_1_port;
SELECT cluster_version_at_least(140003) AS at_least_minimum,
       cluster_version_at_least(140004) AS at_least_above_minimum;
SELECT set_node_citus_version('localhost', :worker_1_port, citus_version_num());
SELECT citus_minimum_cluster_version() = :'local_version' AS restored;

-- senders that are not in pg_dist_node are ignored; the exchange returns the
-- version of the node it runs on
SELECT citus_internal.exchange_node_version(0, 10000) = citus_version_num() AS returns_local_version;
SELECT citus_internal.exchange_node_version(999999, 10000) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() = :'local_version' AS unchanged;

-- versions are tracked per endpoint: after a node moves to an endpoint whose
-- version is not known, the minimum is unknown rather than taken from the old
-- endpoint
SELECT count(*) AS entries_before_move FROM node_version_map()
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND node_port = :worker_1_port;
SELECT citus_update_node(:worker_1_id, 'localhost', 9999);
SELECT citus_minimum_cluster_version() IS NULL AS unknown_after_move,
       citus_minimum_cluster_version_num() IS NULL AS num_unknown_after_move;
-- the versions that are known, those of the coordinator and worker 2, are far
-- above 1.0.0, but whether all nodes run at least that is not known
SELECT cluster_version_at_least(10000) AS at_least_while_unknown;
-- citus_node_versions() shows which node that is
SELECT nodeport = 9999 AS moved_node,
       citus_version IS NULL AS version_unknown,
       last_confirmed IS NULL AS not_confirmed
FROM citus_node_versions() ORDER BY nodeport;

-- In its next iteration, the maintenance daemon drops the entry for the old
-- endpoint, since this node no longer reads from it, so that the entries of
-- nodes that moved or were removed do not fill up the map, and the version of
-- a node that moves back is looked up again
DO $$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN NOT EXISTS (SELECT 1 FROM node_version_map() m WHERE m.database_oid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND NOT EXISTS (SELECT 1 FROM pg_dist_node n WHERE n.nodename = m.node_name AND n.nodeport = m.node_port)); PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT count(*) AS entries_after_move FROM node_version_map()
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND node_port = :worker_1_port;

-- An announced version is not recorded, since the sender might not be the
-- server at the endpoint of the node ID that it announces: a clone that is
-- being promoted announces the node ID of its primary, for example. Only the
-- versions that the maintenance daemon looks up at an endpoint are recorded,
-- and nothing answers at port 9999.
SELECT citus_internal.exchange_node_version(:worker_1_id, citus_version_num()) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() IS NULL AS not_recorded_from_announcement;

-- an announcement of the version that this node has for the endpoint keeps it
SELECT set_node_citus_version('localhost', 9999, citus_version_num());
SELECT citus_internal.exchange_node_version(:worker_1_id, citus_version_num()) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() = :'local_version' AS kept_after_same_version;

-- an announcement of another version removes it, so that the maintenance
-- daemon looks the version up at the endpoint again
SELECT citus_internal.exchange_node_version(:worker_1_id, 140003) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() IS NULL AS removed_after_other_version;
SELECT count(*) AS entries_for_endpoint FROM node_version_map()
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND node_port = 9999;

-- once the node is back, its version is known again
SELECT citus_update_node(:worker_1_id, 'localhost', :worker_1_port);
SELECT public.wait_until_metadata_sync(30000);
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS coordinator_knows_all;
\c - - - :worker_2_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS worker_2_knows_all;
\c - - - :master_port

-- an announcement of another version for a reachable endpoint makes the
-- maintenance daemon look up the version there, which corrects it
SELECT citus_internal.exchange_node_version(:worker_1_id, 140003) = citus_version_num() AS returns_local_version;
SELECT citus_minimum_cluster_version() IS DISTINCT FROM '14.0.3' AS not_recorded_from_announcement;
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS looked_up_again;

-- known peers are rechecked periodically, which corrects a version that went
-- stale without the peer restarting or changing its endpoint
ALTER SYSTEM SET citus.cluster_version_recheck_interval TO '1s';
SELECT pg_reload_conf();
SELECT set_node_citus_version('localhost', :worker_1_port, 140003);
DO $$ BEGIN FOR i IN 1 .. 1800 LOOP EXIT WHEN citus_minimum_cluster_version() IS DISTINCT FROM '14.0.3'; PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT citus_minimum_cluster_version() = :'local_version' AS corrected_by_recheck;
ALTER SYSTEM RESET citus.cluster_version_recheck_interval;
SELECT pg_reload_conf();

--
-- In a second database, the coordinator is not in pg_dist_node, so it
-- announces node ID 0 and nobody announces themselves to it. There, worker 1
-- first fails the exchanges that the coordinator starts, and then logs which
-- backend runs each of them. (A peer that does not have
-- citus_internal.exchange_node_version() at all is not called, but only
-- checked for the function, see test_cluster_version.py.)
--
CREATE DATABASE cluster_version_db;
\c - - - :worker_1_port
CREATE DATABASE cluster_version_db;
\c - - - :worker_2_port
CREATE DATABASE cluster_version_db;
\c cluster_version_db - - :worker_2_port
CREATE EXTENSION citus;
\c cluster_version_db - - :worker_1_port
CREATE EXTENSION citus;
SET citus.enable_ddl_propagation TO off;
CREATE SCHEMA cluster_version;
-- nextval() is not rolled back by the error that the exchange raises
CREATE SEQUENCE cluster_version.coordinator_attempts;
CREATE FUNCTION cluster_version.coordinator_attempt_count() RETURNS bigint
    LANGUAGE sql AS $$
        SELECT CASE WHEN is_called THEN last_value ELSE 0 END
        FROM cluster_version.coordinator_attempts
    $$;
CREATE FUNCTION cluster_version.wait_for_coordinator_attempts(attempt_count int) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1 .. 600 LOOP
        EXIT WHEN cluster_version.coordinator_attempt_count() >= attempt_count;
        PERFORM pg_sleep(0.1);
    END LOOP;
END;
$$;
CREATE TABLE cluster_version.coordinator_exchanges (exchange_id bigserial, backend_pid int);
ALTER FUNCTION citus_internal.exchange_node_version(int, int) RENAME TO original_exchange_node_version;
CREATE FUNCTION citus_internal.exchange_node_version(node_id int, citus_version int) RETURNS int
    LANGUAGE plpgsql AS $$
BEGIN
    IF node_id <> 0 THEN
        RETURN citus_internal.original_exchange_node_version(node_id, citus_version);
    END IF;
    PERFORM nextval('cluster_version.coordinator_attempts');
    RAISE EXCEPTION 'function citus_internal.exchange_node_version(integer, integer) does not exist'
        USING ERRCODE = 'undefined_function';
END;
$$;
\c cluster_version_db - - :master_port
CREATE EXTENSION citus;
SELECT 1 FROM citus_add_node('localhost', :worker_1_port);
SELECT 1 FROM citus_add_node('localhost', :worker_2_port);

-- the first exchange with worker 1 fails, and is not retried on the next
-- iterations of the maintenance daemon (every 2 seconds) but after 5 seconds
\c cluster_version_db - - :worker_1_port
SELECT cluster_version.wait_for_coordinator_attempts(1);
SELECT pg_sleep(2.5);
SELECT cluster_version.coordinator_attempt_count();

-- the coordinator learned the version of worker 2 from its reply, but not the
-- one of worker 1, so the minimum is unknown
\c regression - - :master_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN EXISTS (SELECT 1 FROM node_version_map() WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db')); PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT node_port = :worker_2_port AS is_worker_2, citus_version = citus_version_num() AS is_local_version
FROM node_version_map() WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db');
\c cluster_version_db - - :master_port
SELECT citus_minimum_cluster_version() IS NULL AS unknown_while_exchanges_fail;

-- the delay doubles with each failure, so there is no retry within 7 seconds
-- of the second attempt
\c cluster_version_db - - :worker_1_port
SELECT cluster_version.wait_for_coordinator_attempts(2);
SELECT pg_sleep(7);
SELECT cluster_version.coordinator_attempt_count();

-- once the exchanges with worker 1 succeed, the next retry learns its version
SET citus.enable_ddl_propagation TO off;
CREATE OR REPLACE FUNCTION citus_internal.exchange_node_version(node_id int, citus_version int) RETURNS int
    LANGUAGE plpgsql AS $$
BEGIN
    IF node_id = 0 THEN
        INSERT INTO cluster_version.coordinator_exchanges (backend_pid) VALUES (pg_backend_pid());
    END IF;
    RETURN citus_internal.original_exchange_node_version(node_id, citus_version);
END;
$$;
\c cluster_version_db - - :master_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS coordinator_knows_all;

-- worker 2 only has a version for worker 1, since the coordinator is not in its
-- pg_dist_node
\c regression - - :worker_2_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN EXISTS (SELECT 1 FROM node_version_map() WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db')); PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT node_port = :worker_1_port AS is_worker_1
FROM node_version_map() WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db');

-- versions are kept per database: a stale version of worker 2 in the second
-- database does not affect this one
\c cluster_version_db - - :master_port
CREATE FUNCTION set_node_citus_version(node_name text, node_port int, citus_version int)
    RETURNS void
    LANGUAGE C STRICT
    AS 'citus', $$set_node_citus_version$$;
SELECT set_node_citus_version('localhost', :worker_2_port, 140003);
SELECT citus_minimum_cluster_version();
\c regression - - :master_port
SELECT citus_minimum_cluster_version() = :'local_version' AS other_database_unaffected;

-- no peer announces itself to a coordinator that is not in their
-- pg_dist_node, so only its rechecks correct a stale version
\c cluster_version_db - - :master_port
ALTER SYSTEM SET citus.cluster_version_recheck_interval TO '1s';
SELECT pg_reload_conf();
DO $$ BEGIN FOR i IN 1 .. 1800 LOOP EXIT WHEN citus_minimum_cluster_version() IS DISTINCT FROM '14.0.3'; PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT citus_minimum_cluster_version() = :'local_version' AS corrected_by_recheck;

-- exchanges borrow the idle connection that the deadlock detection of the
-- coordinator keeps to worker 1, so the retry and the rechecks all ran in one
-- backend, which stays connected
\c cluster_version_db - - :worker_1_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN (SELECT count(*) FROM cluster_version.coordinator_exchanges) >= 3; PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT count(DISTINCT backend_pid) AS backends,
       bool_and(backend_pid IN (SELECT pid FROM pg_stat_activity)) AS connected
FROM cluster_version.coordinator_exchanges;

-- without an idle connection to borrow, e.g. while deadlock detection is
-- disabled, an exchange opens a connection of its own and closes it right
-- after instead of leaving it cached; restart the maintenance daemon, so that
-- it has no cached connections either
\c cluster_version_db - - :master_port
ALTER SYSTEM SET citus.distributed_deadlock_detection_factor TO -1;
ALTER SYSTEM SET citus.recover_2pc_interval TO -1;
SELECT pg_reload_conf();
SELECT pg_terminate_backend(pid) FROM pg_stat_activity
WHERE application_name = 'Citus Maintenance Daemon' AND datname = current_database();
DO $$ BEGIN FOR i IN 1 .. 600 LOOP PERFORM pg_stat_clear_snapshot(); EXIT WHEN NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'Citus Maintenance Daemon' AND datname = current_database()); PERFORM pg_sleep(0.1); END LOOP; END $$;
\c cluster_version_db - - :worker_1_port
TRUNCATE cluster_version.coordinator_exchanges;
-- wait until both peers are due for a recheck (1s plus up to 25% jitter),
-- so that the first iteration of the new daemon exchanges right away
SELECT pg_sleep(1.5);
\c cluster_version_db - - :master_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP PERFORM pg_stat_clear_snapshot(); EXIT WHEN EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'Citus Maintenance Daemon' AND datname = current_database()); PERFORM pg_sleep(0.1); END LOOP; END $$;
\c cluster_version_db - - :worker_1_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP PERFORM pg_stat_clear_snapshot(); EXIT WHEN EXISTS (SELECT 1 FROM cluster_version.coordinator_exchanges) AND NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = (SELECT backend_pid FROM cluster_version.coordinator_exchanges ORDER BY exchange_id LIMIT 1)); PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT backend_pid IN (SELECT pid FROM pg_stat_activity) AS connected
FROM cluster_version.coordinator_exchanges ORDER BY exchange_id LIMIT 1;
\c cluster_version_db - - :master_port
ALTER SYSTEM RESET citus.distributed_deadlock_detection_factor;
ALTER SYSTEM RESET citus.recover_2pc_interval;
ALTER SYSTEM RESET citus.cluster_version_recheck_interval;
SELECT pg_reload_conf();

-- The map has room for citus.max_worker_nodes_tracked entries, for all
-- databases together, and does not grow beyond that. While tracking is off,
-- so that no maintenance daemon records or prunes versions, make the
-- coordinator forget the version of worker 1 in this database, and fill the
-- map from a database without Citus, whose entries no maintenance daemon
-- prunes.
ALTER SYSTEM SET citus.enable_cluster_version_tracking TO off;
SELECT pg_reload_conf();
-- the maintenance daemons apply the reload as soon as they get the signal
SELECT pg_sleep(0.5);
SELECT nodeid AS db_worker_1_id FROM pg_dist_node WHERE nodeport = :worker_1_port \gset
SELECT citus_internal.exchange_node_version(:db_worker_1_id, 140003) = citus_version_num() AS returns_local_version;
\c regression - - :master_port
CREATE DATABASE cluster_version_filler;
\c cluster_version_filler - - :master_port
CREATE FUNCTION node_version_map(OUT database_oid oid, OUT node_name text, OUT node_port int,
                                 OUT citus_version int, OUT recorded_at timestamptz)
    RETURNS SETOF record
    LANGUAGE C STRICT
    AS 'citus', $$node_version_map$$;
CREATE FUNCTION set_node_citus_version(node_name text, node_port int, citus_version int)
    RETURNS void
    LANGUAGE C STRICT
    AS 'citus', $$set_node_citus_version$$;
SELECT count(*) > 0 AS filled
FROM (SELECT set_node_citus_version('filler', port, 150000)
      FROM generate_series(1, current_setting('citus.max_worker_nodes_tracked')::int -
                              (SELECT count(*) FROM node_version_map())::int) AS port) AS fill;
-- a version that does not fit is not recorded, which is logged once per process
SELECT set_node_citus_version('localhost', 1, 150000);
SELECT set_node_citus_version('localhost', 2, 150000);
SELECT count(*) = current_setting('citus.max_worker_nodes_tracked')::int AS map_is_full
FROM node_version_map();
SELECT count(*) AS worker_1_entries FROM node_version_map()
WHERE node_port = :worker_1_port
  AND database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db');

-- Once tracking is on again, the coordinator looks up the version of worker 1,
-- which does not fit, so it retries after 5 seconds, like after a failed
-- exchange, rather than on the next iterations of the maintenance daemon
\c cluster_version_db - - :worker_1_port
TRUNCATE cluster_version.coordinator_exchanges;
\c cluster_version_db - - :master_port
ALTER SYSTEM RESET citus.enable_cluster_version_tracking;
SELECT pg_reload_conf();
\c cluster_version_db - - :worker_1_port
DO $$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN EXISTS (SELECT 1 FROM cluster_version.coordinator_exchanges); PERFORM pg_sleep(0.1); END LOOP; END $$;
SELECT pg_sleep(2.5);
SELECT count(*) AS coordinator_exchanges FROM cluster_version.coordinator_exchanges;
\c cluster_version_db - - :master_port
SELECT citus_minimum_cluster_version() IS NULL AS unknown_while_map_is_full;

-- dropping the database without Citus makes room, so that the retry records
-- the version
\c regression - - :master_port
DROP DATABASE cluster_version_filler;
\c cluster_version_db - - :master_port
:wait_until_versions_known
SELECT citus_minimum_cluster_version() = :'local_version' AS recorded_once_there_is_room;

-- every node keeps the versions it learned in the second database, until the
-- maintenance daemons of the other databases prune them after it is dropped
\c regression - - :master_port
SELECT result FROM run_command_on_all_nodes($$
    SELECT count(*) > 0 FROM node_version_map()
    WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = 'cluster_version_db')
$$) ORDER BY nodeid;
DROP DATABASE cluster_version_db WITH (FORCE);
\c - - - :worker_1_port
DROP DATABASE cluster_version_db WITH (FORCE);
\c - - - :worker_2_port
DROP DATABASE cluster_version_db WITH (FORCE);
\c - - - :master_port
DO $do$ BEGIN FOR i IN 1 .. 600 LOOP EXIT WHEN (SELECT bool_and(result::bool) FROM run_command_on_all_nodes($$SELECT NOT EXISTS (SELECT 1 FROM node_version_map() WHERE database_oid NOT IN (SELECT oid FROM pg_database))$$)); PERFORM pg_sleep(0.1); END LOOP; END $do$;
SELECT result FROM run_command_on_all_nodes($$
    SELECT count(*) FROM node_version_map() WHERE database_oid NOT IN (SELECT oid FROM pg_database)
$$) ORDER BY nodeid;
DROP FUNCTION node_version_map();
DROP FUNCTION set_node_citus_version(text, int, int);
DROP FUNCTION cluster_version_at_least(int);
