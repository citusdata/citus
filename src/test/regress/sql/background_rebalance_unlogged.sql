CREATE SCHEMA background_rebalance_unlogged;
SET search_path TO background_rebalance_unlogged;
SET citus.shard_replication_factor TO 1;

-- Earlier tests may leave cleanup records for removed nodes.
SELECT coalesce(max(record_id), 0) AS last_cleanup_record_id FROM pg_dist_cleanup \gset

-- Start with all four colocated shard groups on the first worker.
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', false);
CREATE TABLE logged_table (id int PRIMARY KEY);
SELECT create_distributed_table('logged_table', 'id', shard_count => 4, colocate_with => 'none');
CREATE UNLOGGED TABLE unlogged_table (id int PRIMARY KEY);
SELECT create_distributed_table('unlogged_table', 'id', colocate_with => 'logged_table');
INSERT INTO logged_table SELECT generate_series(1, 20);
INSERT INTO unlogged_table SELECT generate_series(1, 20);
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', true);

-- The preview shows moves for both tables. The transfer mode is chosen at start.
SELECT table_name, count(*) AS planned_moves
FROM get_rebalance_table_shards_plan(rebalance_strategy => 'by_shard_count')
GROUP BY table_name ORDER BY table_name::text;

-- A primary key passes replica identity validation, but the unlogged table
-- still prevents a logical move. Report that before creating a background job.
SELECT count(*) AS jobs_before FROM pg_dist_background_job \gset
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count', shard_transfer_mode => 'auto');
SELECT count(*) = :jobs_before AS no_job_created FROM pg_dist_background_job;

-- The same shard groups can move when writes are blocked during the copy.
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count', shard_transfer_mode => 'block_writes') AS blocking_job_id \gset
SELECT citus_job_wait(:blocking_job_id);
SELECT state FROM pg_dist_background_job WHERE job_id = :blocking_job_id;
SELECT table_name, nodeport = :worker_2_port AS second_worker, count(*) AS shards
FROM citus_shards
WHERE table_name IN ('logged_table'::regclass, 'unlogged_table'::regclass)
  AND nodeport IN (:worker_1_port, :worker_2_port)
GROUP BY table_name, second_worker ORDER BY table_name::text, second_worker;
SELECT count(*) AS rows FROM logged_table JOIN unlogged_table USING (id);

SET client_min_messages TO WARNING;
CALL citus_cleanup_orphaned_resources();
SELECT count(*) AS not_cleaned_up FROM pg_dist_cleanup WHERE record_id > :last_cleanup_record_id;
RESET client_min_messages;
DROP TABLE unlogged_table, logged_table;

-- PostgreSQL 17 allows an unlogged partitioned parent with logged leaves.
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', false);
DO $$
BEGIN
    IF current_setting('server_version_num')::int < 180000 THEN
        EXECUTE 'CREATE UNLOGGED TABLE partitioned_table (id int PRIMARY KEY) PARTITION BY RANGE (id)';
    ELSE
        CREATE TABLE partitioned_table (id int PRIMARY KEY) PARTITION BY RANGE (id);
    END IF;
END;
$$;

CREATE TABLE logged_partition PARTITION OF partitioned_table
    FOR VALUES FROM (1) TO (21);
SELECT create_distributed_table('partitioned_table', 'id',
    shard_count => 4, colocate_with => 'none');
INSERT INTO partitioned_table SELECT generate_series(1, 20);
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', true);

SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'force_logical') AS logical_job_id \gset
SELECT citus_job_wait(:logical_job_id);
SELECT state FROM pg_dist_background_job WHERE job_id = :logical_job_id;
SELECT count(*) AS moved_leaf_shards FROM citus_shards
WHERE table_name = 'logged_partition'::regclass AND nodeport = :worker_2_port;
SELECT count(*) AS rows FROM partitioned_table;

SET client_min_messages TO WARNING;
CALL citus_cleanup_orphaned_resources();
SELECT count(*) AS not_cleaned_up FROM pg_dist_cleanup WHERE record_id > :last_cleanup_record_id;
RESET client_min_messages;
DROP TABLE partitioned_table;

-- Give worker 2 shards to receive and a reference table it still needs to copy.
SELECT citus_remove_node('localhost', :worker_2_port);
CREATE TABLE logged_move_source (id int PRIMARY KEY);
SELECT create_distributed_table('logged_move_source', 'id',
    shard_count => 4, colocate_with => 'none');
CREATE UNLOGGED TABLE unlogged_ref (id int PRIMARY KEY);
SELECT create_reference_table('unlogged_ref');
INSERT INTO unlogged_ref VALUES (1);

SET citus.replicate_reference_tables_on_activate TO off;
SELECT 1 FROM citus_add_node('localhost', :worker_2_port);
RESET citus.replicate_reference_tables_on_activate;

SELECT NOT EXISTS (
    SELECT FROM citus_shards
    WHERE table_name = 'unlogged_ref'::regclass AND nodeport = :worker_2_port
) AS reference_copy_missing;

SELECT count(*) AS jobs_before FROM pg_dist_background_job \gset
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'auto', parallel_transfer_reference_tables => true);
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'force_logical_auto_identity', parallel_transfer_reference_tables => true);
SELECT count(*) = :jobs_before AS no_job_created FROM pg_dist_background_job;

SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'block_writes', parallel_transfer_reference_tables => true) AS reference_job_id \gset
SELECT citus_job_wait(:reference_job_id);
SELECT state FROM pg_dist_background_job WHERE job_id = :reference_job_id;
SELECT EXISTS (
    SELECT FROM run_command_on_placements('unlogged_ref', $$ SELECT id FROM %s $$)
    WHERE nodeport = :worker_2_port AND success AND result = '1'
) AS copied_to_worker;

SET client_min_messages TO WARNING;
CALL citus_cleanup_orphaned_resources();
SELECT count(*) AS not_cleaned_up FROM pg_dist_cleanup WHERE record_id > :last_cleanup_record_id;
RESET client_min_messages;
DROP TABLE logged_move_source, unlogged_ref;

-- Append tables share the invalid colocation ID. Validate each relation even
-- when several moves have already been planned for another append table.
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', false);
CREATE TABLE logged_append (id int);
SELECT create_distributed_table('logged_append', 'id', 'append');
SELECT count(master_create_empty_shard('logged_append')) FROM generate_series(1, 4);
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', true);

-- A logged append table passes validation. Roll back the job so its two
-- planned moves are still present when we introduce the unlogged table.
BEGIN;
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'force_logical') IS NOT NULL AS scheduled;
ROLLBACK;

SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', false);
CREATE UNLOGGED TABLE unlogged_append (id int);
SELECT create_distributed_table('unlogged_append', 'id', 'append');
SELECT count(master_create_empty_shard('unlogged_append')) FROM generate_series(1, 4);
SELECT citus_set_node_property('localhost', :worker_2_port, 'shouldhaveshards', true);
SELECT table_name, count(*) AS planned_moves
FROM get_rebalance_table_shards_plan(rebalance_strategy => 'by_shard_count')
GROUP BY table_name ORDER BY table_name::text;
SELECT citus_rebalance_start(rebalance_strategy => 'by_shard_count',
    shard_transfer_mode => 'force_logical');
DROP TABLE logged_append, unlogged_append;
DROP SCHEMA background_rebalance_unlogged;
