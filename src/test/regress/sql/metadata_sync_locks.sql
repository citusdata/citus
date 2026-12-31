--
-- METADATA_SYNC_LOCKS
--
-- Tests that nontransactional metadata sync does not keep the locks that it acquires on
-- the relations on the coordinator while generating the commands.
--

CREATE SCHEMA metadata_sync_locks;
SET search_path TO metadata_sync_locks;
SET citus.next_shard_id TO 9600000;
SET citus.shard_count TO 2;
SET citus.shard_replication_factor TO 1;

CREATE TABLE table_with_sequences (id bigserial PRIMARY KEY, value int GENERATED ALWAYS AS IDENTITY);
SELECT create_distributed_table('table_with_sequences', 'id');
CREATE TABLE referencing_table (id bigint PRIMARY KEY REFERENCES table_with_sequences (id));
SELECT create_distributed_table('referencing_table', 'id');
CREATE TABLE partitioned_table (id int, day int) PARTITION BY RANGE (day);
CREATE TABLE partition_1 PARTITION OF partitioned_table FOR VALUES FROM (1) TO (2);
CREATE TABLE partition_2 PARTITION OF partitioned_table FOR VALUES FROM (2) TO (3);
SELECT create_distributed_table('partitioned_table', 'id');
CREATE VIEW dist_view AS SELECT id FROM table_with_sequences;

CREATE FUNCTION locks_of_metadata_sync() RETURNS bigint LANGUAGE sql AS $$
    SELECT count(*) FROM pg_locks JOIN pg_class ON pg_class.oid = relation
    WHERE relnamespace = 'metadata_sync_locks'::regnamespace AND pid <> pg_backend_pid()
$$;

-- We can see the locks only while the metadata sync is running. So, worker 2 asks the
-- coordinator for them each time it is about to create the view, which happens after all the
-- tables are created, or attach a partition, which happens at the end.
\c - - - :worker_2_port
SET citus.enable_ddl_propagation TO off;
SET client_min_messages TO WARNING;
CREATE TABLE public.lock_counts (command text, lock_count text);
CREATE FUNCTION public.save_lock_count() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_query() ~ 'VIEW metadata_sync_locks.dist_view|metadata_sync_locks.partitioned_table ATTACH' THEN
        INSERT INTO public.lock_counts
        SELECT tg_tag, result
        FROM run_command_on_coordinator('SELECT metadata_sync_locks.locks_of_metadata_sync()');
    END IF;
END $$;
CREATE EVENT TRIGGER save_lock_count ON ddl_command_start EXECUTE FUNCTION public.save_lock_count();
\c - - - :master_port

SET citus.metadata_sync_mode TO 'nontransactional';
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
SET citus.metadata_sync_connections_per_node TO 3;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);

\c - - - :worker_2_port
SELECT command, lock_count, count(*) FROM public.lock_counts GROUP BY 1, 2 ORDER BY 1, 2;
SET citus.enable_ddl_propagation TO off;
SET client_min_messages TO WARNING;
DROP EVENT TRIGGER save_lock_count;
DROP FUNCTION public.save_lock_count();
DROP TABLE public.lock_counts;
\c - - - :master_port

SET client_min_messages TO WARNING;
DROP SCHEMA metadata_sync_locks CASCADE;
