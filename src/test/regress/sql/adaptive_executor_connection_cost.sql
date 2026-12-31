--
-- ADAPTIVE_EXECUTOR_CONNECTION_COST
--
-- The adaptive executor only opens additional connections to a worker node if they
-- are worth their costs, which depends on how long it takes to establish them.
--
CREATE SCHEMA adaptive_executor_connection_cost;
SET search_path TO adaptive_executor_connection_cost;

SET citus.shard_replication_factor TO 1;
SET citus.next_shard_id TO 801010000;

-- 3 and 16 shards per worker node
CREATE TABLE few_shards (x int, task_number int);
SELECT create_distributed_table('few_shards', 'x', shard_count := 6, colocate_with := 'none');
CREATE TABLE many_shards (x int, task_number int);
SELECT create_distributed_table('many_shards', 'x', shard_count := 32, colocate_with := 'none');

-- Add 1 row to each shard, such that each task sleeps exactly once in the tests below. The
-- tasks for a worker node are executed in the order of their number.
CREATE FUNCTION rows_for_all_shards(table_name regclass)
RETURNS TABLE (x int, task_number bigint)
LANGUAGE sql
AS $$
  SELECT min(x), row_number() OVER (PARTITION BY nodeport ORDER BY shardid)
  FROM (SELECT x, get_shard_id_for_distribution_column(table_name, x) AS shardid
        FROM generate_series(1, 1000) x) shards
  JOIN pg_dist_shard_placement USING (shardid)
  GROUP BY nodeport, shardid;
$$;
INSERT INTO few_shards SELECT * FROM rows_for_all_shards('few_shards');
INSERT INTO many_shards SELECT * FROM rows_for_all_shards('many_shards');

-- Returns how many connections this session has to the worker node that executes it. The
-- result does not change within a transaction.
CREATE FUNCTION connection_count()
RETURNS bigint
LANGUAGE sql VOLATILE
AS $$
  SELECT count(*) FROM pg_stat_activity
  WHERE application_name = current_setting('application_name');
$$;

-- Returns whether the second statement uses more than one connection per worker node. The
-- first one takes 1.6 seconds over one connection, and both read from a reference table.
CREATE TABLE reference_table (factor int);
SELECT create_reference_table('reference_table');
INSERT INTO reference_table VALUES (1);
CREATE FUNCTION later_statement_runs_in_parallel()
RETURNS boolean
LANGUAGE plpgsql
AS $$
BEGIN
  PERFORM count(*) FROM many_shards, reference_table WHERE pg_sleep(0.1 * factor) IS NOT NULL;

  RETURN (SELECT count(DISTINCT pid) > 2
          FROM (SELECT pg_backend_pid() AS pid FROM few_shards, reference_table
                WHERE pg_sleep(0.1 * factor) IS NOT NULL OFFSET 0) backends);
END;
$$;

-- Delays all new connections to the worker nodes. It takes a moment until that works. We
-- wait for it over connections that are already open, such that we do not open slow ones.
CREATE PROCEDURE delay_new_connections(seconds int)
LANGUAGE plpgsql
AS $$
BEGIN
  PERFORM run_command_on_workers('ALTER SYSTEM SET pre_auth_delay TO ' || seconds);
  PERFORM run_command_on_workers('SELECT pg_reload_conf()');

  FOR i IN 1..100 LOOP
    IF (SELECT bool_and(current_setting('pre_auth_delay')::interval =
                        make_interval(secs => seconds))
        FROM few_shards)
    THEN
      RETURN;
    END IF;
    PERFORM pg_sleep(0.1);
  END LOOP;

  RAISE EXCEPTION 'could not change pre_auth_delay';
END;
$$;

-- make sure that there is exactly 1 connection to each worker node
SET citus.max_adaptive_executor_pool_size TO 1;
SET citus.max_cached_conns_per_worker TO 1;
SELECT count(*) FROM few_shards;

-- from now on, it takes 1 second to establish a connection
CALL delay_new_connections(1);

SET citus.max_adaptive_executor_pool_size TO 4;
SET citus.executor_slow_start_interval TO '10ms';
SET citus.enable_cost_based_connection_establishment TO on;

-- The next 2 connections take longer than the earlier ones. That could be a coincidence, or
-- they slowed each other down because we opened them at the same time. So we still open
-- another one.
BEGIN;
SET LOCAL citus.force_max_query_parallelization TO on;
SELECT count(*) FROM few_shards;
SET LOCAL citus.force_max_query_parallelization TO off;
SELECT count(*) FROM many_shards WHERE pg_sleep(0.2) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

\c - - - :master_port
SET search_path TO adaptive_executor_connection_cost;
SET citus.max_adaptive_executor_pool_size TO 4;
SET citus.max_cached_conns_per_worker TO 1;
SET citus.executor_slow_start_interval TO '10ms';
SET citus.enable_cost_based_connection_establishment TO on;

-- If the very first connection of a session takes 1 second, we expect that the next one
-- does as well. The second task takes longer than that, but we expect that the existing
-- connection finishes it and the last one before a new connection would finish the last one.
BEGIN;
SELECT count(*) FROM few_shards
WHERE pg_sleep(CASE task_number WHEN 1 THEN 0.1 WHEN 2 THEN 1.3 ELSE 0 END) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- If only the 15th of 16 tasks takes long, we do not know how long it still takes, so we
-- open a connection for the last one. We notice that although the average task is short.
BEGIN;
SELECT count(*) FROM many_shards
WHERE pg_sleep(CASE WHEN task_number = 15 THEN 2 ELSE 0 END) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- 7 tasks of 250ms are 1.75 seconds of work. Some of it is left when another connection is
-- ready, but not enough to open connections to nodes that seem to be busy.
BEGIN;
SELECT count(*) FROM many_shards
WHERE pg_sleep(CASE WHEN task_number > 9 THEN 0.25 ELSE 0 END) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- If only one connection reads from a reference table, later statements in the transaction
-- have to use that connection as well. To avoid that, we open another connection, although
-- there is even less work than in the previous query.
SELECT later_statement_runs_in_parallel();

-- We do not open it if the existing connection finishes all tasks in the meantime.
BEGIN;
SET LOCAL citus.executor_slow_start_interval TO '200ms';
SELECT count(*) FROM many_shards, reference_table WHERE pg_sleep(0.02 * factor) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- The 7th of 16 tasks takes 0.9 seconds. We expect that the other 9 take that long as well,
-- which is enough work for another connection, although the average task is much shorter.
BEGIN;
SELECT count(*) FROM many_shards
WHERE pg_sleep(CASE WHEN task_number = 7 THEN 0.9 ELSE 0 END) IS NOT NULL;
SELECT min(connection_count()) > 1 AS opened_more_connections FROM few_shards;
COMMIT;

-- we would open more connections even for tasks of 10ms if we did not consider the costs
BEGIN;
SET LOCAL citus.enable_cost_based_connection_establishment TO off;
SELECT count(*) FROM few_shards WHERE pg_sleep(0.01) IS NOT NULL;
SET LOCAL citus.enable_cost_based_connection_establishment TO on;
SELECT min(connection_count()) > 1 AS opened_more_connections FROM few_shards;
COMMIT;

-- We do not consider the costs of connections that stay open for later queries. That
-- includes worker nodes to which the transaction already has a connection.
SET citus.max_cached_conns_per_worker TO 4;
BEGIN;
UPDATE many_shards SET task_number = task_number WHERE x = 1;
UPDATE many_shards SET task_number = task_number;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- The 4 connections of the previous step are still open, so they are free to use. We do
-- not open any others, although the pool could have 8.
SET citus.max_cached_conns_per_worker TO 1;
BEGIN;
SET LOCAL citus.max_adaptive_executor_pool_size TO 8;
SELECT count(DISTINCT pid) > 2 AS used_open_connections
FROM (SELECT pg_backend_pid() AS pid FROM many_shards
      WHERE pg_sleep(0.01) IS NOT NULL OFFSET 0) backends;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- After 5 seconds, the nodes might not be busy anymore. However, all connections took 1
-- second so far, so new ones would probably not be ready before the tasks are finished.
SELECT pg_sleep(5.1);
BEGIN;
SET LOCAL citus.executor_slow_start_interval TO '300ms';
SELECT count(*) FROM many_shards WHERE pg_sleep(0.03) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

-- As long as no task has finished, we do not know how long the tasks take, so we open
-- connections.
BEGIN;
SELECT count(*) FROM few_shards WHERE pg_sleep(0.2) IS NOT NULL;
SELECT min(connection_count()) > 1 AS opened_more_connections FROM few_shards;
COMMIT;

-- The nodes are still busy, so the measured times now count for 10 seconds.
SELECT pg_sleep(5.1);
BEGIN;
SELECT count(*) FROM few_shards WHERE pg_sleep(0.2) IS NOT NULL;
SELECT min(connection_count()), max(connection_count()) FROM few_shards;
COMMIT;

CALL delay_new_connections(0);
SELECT success FROM run_command_on_workers('ALTER SYSTEM RESET pre_auth_delay');
SET client_min_messages TO WARNING;
DROP SCHEMA adaptive_executor_connection_cost CASCADE;
