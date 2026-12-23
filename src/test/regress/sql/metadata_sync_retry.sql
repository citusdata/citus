--
-- METADATA_SYNC_RETRY
--
-- Tests that nontransactional metadata sync sends the commands again to a worker
-- that reports a deadlock, and that repeating a metadata sync that failed halfway
-- does not touch unrelated tables.
--

CREATE SCHEMA metadata_sync_retry;
SET search_path TO metadata_sync_retry;
SET citus.next_shard_id TO 9400000;
SET citus.shard_count TO 2;
SET citus.shard_replication_factor TO 1;

CREATE TABLE customers (customer_id int PRIMARY KEY);
CREATE TABLE orders (customer_id int REFERENCES customers (customer_id), order_id int);
SELECT create_distributed_table('customers', 'customer_id');
SELECT create_distributed_table('orders', 'customer_id');
INSERT INTO customers VALUES (1), (2), (3);
INSERT INTO orders VALUES (1, 10), (2, 20), (3, 30);

--
-- On the workers, count how many times metadata sync tries to create the "orders"
-- shell table, and fail the first "failure_count" attempts with "error_code".
-- The sequence also counts the failed attempts because it is not transactional.
--
\set create_failure_injection 'CREATE SCHEMA sync_failure; CREATE SEQUENCE sync_failure.attempts; CREATE TABLE sync_failure.settings AS SELECT 0 AS failure_count, ''40P01''::text AS error_code; CREATE FUNCTION sync_failure.inject() RETURNS event_trigger LANGUAGE plpgsql AS $$ DECLARE settings record; BEGIN IF EXISTS (SELECT 1 FROM pg_event_trigger_ddl_commands() WHERE command_tag = ''CREATE TABLE'' AND object_identity = ''metadata_sync_retry.orders'') THEN SELECT * INTO settings FROM sync_failure.settings; IF nextval(''sync_failure.attempts'') <= settings.failure_count THEN RAISE EXCEPTION ''injected failure'' USING ERRCODE = settings.error_code; END IF; END IF; END $$; CREATE EVENT TRIGGER inject_sync_failure ON ddl_command_end WHEN TAG IN (''CREATE TABLE'') EXECUTE FUNCTION sync_failure.inject();'

-- worker 1 reports a deadlock for the first attempt, and worker 2 for the first two
\c - - - :worker_1_port
SET citus.enable_ddl_propagation TO OFF;
:create_failure_injection
UPDATE sync_failure.settings SET failure_count = 1;
\c - - - :worker_2_port
SET citus.enable_ddl_propagation TO OFF;
:create_failure_injection
UPDATE sync_failure.settings SET failure_count = 2;

\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SELECT start_metadata_sync_to_all_nodes();

-- we did not send the commands to worker 1 again after they succeeded
SELECT nodeport = :worker_2_port AS is_worker_2, result AS attempts
FROM run_command_on_workers('SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM sync_failure.attempts')
ORDER BY nodeport;

-- both workers have the tables, the foreign key and the shard metadata
SELECT nodeport = :worker_2_port AS is_worker_2, result
FROM run_command_on_workers('SELECT count(*) FROM metadata_sync_retry.orders JOIN metadata_sync_retry.customers USING (customer_id)')
ORDER BY nodeport;
SELECT nodeport = :worker_2_port AS is_worker_2, result
FROM run_command_on_workers($$SELECT count(*) FROM pg_constraint WHERE conrelid = 'metadata_sync_retry.orders'::regclass AND contype = 'f'$$)
ORDER BY nodeport;

-- we give up after the third attempt and report the error from the worker
\c - - - :worker_2_port
UPDATE sync_failure.settings SET failure_count = 3;
ALTER SEQUENCE sync_failure.attempts RESTART;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\echo :LAST_ERROR_SQLSTATE

-- we do not retry other errors, but also report them as they are
\c - - - :worker_2_port
SELECT CASE WHEN is_called THEN last_value ELSE 0 END AS attempts FROM sync_failure.attempts;
UPDATE sync_failure.settings SET failure_count = 1, error_code = '23505';
ALTER SEQUENCE sync_failure.attempts RESTART;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\echo :LAST_ERROR_SQLSTATE

\c - - - :worker_2_port
SELECT CASE WHEN is_called THEN last_value ELSE 0 END AS attempts FROM sync_failure.attempts;
SET client_min_messages TO WARNING;
DROP SCHEMA sync_failure CASCADE;
\c - - - :worker_1_port
SET client_min_messages TO WARNING;
DROP SCHEMA sync_failure CASCADE;

-- syncing again repairs the worker
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
SELECT nodeport = :worker_2_port AS is_worker_2, result
FROM run_command_on_workers('SELECT count(*) FROM metadata_sync_retry.orders JOIN metadata_sync_retry.customers USING (customer_id)')
ORDER BY nodeport;

--
-- The worker commits after dropping each shell table. So, if there is a deadlock after it
-- dropped some of them, it finds pg_dist_partition records of the dropped tables when we
-- send the command again. For them, regclass::text is the OID of the dropped table. We
-- should not take it for the name of a table.
--
-- To test that, drop a table, create an unrelated table whose name is the OID of the dropped
-- one, and then report a deadlock.
--
\c - - - :worker_2_port
SET citus.enable_ddl_propagation TO OFF;
CREATE SCHEMA sync_failure;
CREATE SEQUENCE sync_failure.attempts;
CREATE TABLE sync_failure.unrelated_table (table_name text);
\set ECHO none
SELECT replace(pg_get_functiondef('pg_catalog.worker_drop_all_shell_tables'::regproc),
               'pg_catalog.worker_drop_all_shell_tables', 'sync_failure.drop_all_shell_tables') \gexec
\set ECHO all
CREATE OR REPLACE PROCEDURE pg_catalog.worker_drop_all_shell_tables(singletransaction bool DEFAULT true)
LANGUAGE plpgsql AS $$
DECLARE
    dropped_table_id oid := to_regclass('metadata_sync_retry.orders');
BEGIN
    IF nextval('sync_failure.attempts') = 1 THEN
        PERFORM pg_catalog.worker_drop_shell_table('metadata_sync_retry.orders');
        EXECUTE format('CREATE TABLE public.%I (id int)', dropped_table_id);
        INSERT INTO sync_failure.unrelated_table VALUES (format('public.%I', dropped_table_id));
        COMMIT;
        RAISE EXCEPTION 'injected failure' USING ERRCODE = '40P01';
    END IF;
    CALL sync_failure.drop_all_shell_tables(singletransaction);
END $$;

\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.worker_min_messages TO WARNING;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);

\c - - - :worker_2_port
SELECT last_value AS attempts FROM sync_failure.attempts;
SELECT to_regclass(table_name) IS NOT NULL AS still_exists FROM sync_failure.unrelated_table;
SELECT count(*) FROM metadata_sync_retry.orders JOIN metadata_sync_retry.customers USING (customer_id);

SET citus.enable_ddl_propagation TO OFF;
SET client_min_messages TO WARNING;
\set ECHO none
SELECT 'DROP TABLE ' || table_name FROM sync_failure.unrelated_table \gexec
SELECT replace(pg_get_functiondef('sync_failure.drop_all_shell_tables'::regproc),
               'sync_failure.drop_all_shell_tables', 'pg_catalog.worker_drop_all_shell_tables') \gexec
\set ECHO all
DROP SCHEMA sync_failure CASCADE;
RESET client_min_messages;

-- also call the two functions that take such a text directly
SET search_path TO metadata_sync_retry;
CREATE TABLE "1234567890" (id serial);
SELECT worker_drop_sequence_dependency('1234567890');
SELECT worker_drop_shell_table('1234567890');

-- the table still exists and owns the sequence
SELECT pg_get_serial_sequence('"1234567890"', 'id');

-- regclass quotes the names that look like an OID, so we can still drop such tables
SELECT '"1234567890"'::regclass::text AS quoted_name \gset
SELECT worker_drop_shell_table(:'quoted_name');
SELECT to_regclass('"1234567890"') IS NULL AS dropped;

\c - - - :master_port
SET client_min_messages TO WARNING;
DROP SCHEMA metadata_sync_retry CASCADE;
