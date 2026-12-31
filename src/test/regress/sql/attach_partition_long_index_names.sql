--
-- ATTACH_PARTITION_LONG_INDEX_NAMES
--
-- When attaching a partition, Postgres creates the indexes that only the parent has.
-- If the names that it generates for them on the shards are too long, they do not
-- include the whole shard id, and can be the same for all the shards on a node. Test
-- that attaching the shards in parallel does not cause a self-deadlock then.
--
CREATE SCHEMA attach_partition_long_index_names;
SET search_path TO attach_partition_long_index_names;
SET citus.next_shard_id TO 9088000;
SET citus.shard_count TO 32;
SET citus.shard_replication_factor TO 1;
-- the deadlock would last forever if the distributed deadlock detection is disabled
SET statement_timeout TO '60s';
-- attach each shard over a separate connection
SET citus.force_max_query_parallelization TO on;
SET client_min_messages TO WARNING;

CREATE TABLE sensor_measurements (
    sensor_id int NOT NULL,
    location_id int NOT NULL,
    measured_at timestamp NOT NULL
) PARTITION BY RANGE (measured_at);
ALTER TABLE sensor_measurements ADD CONSTRAINT measurement_key UNIQUE (sensor_id, location_id, measured_at);
CREATE UNIQUE INDEX measurement_unique_idx ON sensor_measurements (sensor_id, location_id, measured_at);
CREATE INDEX measurement_location_idx ON sensor_measurements (location_id, measured_at);
CREATE INDEX measurement_location_desc_idx ON sensor_measurements (location_id, measured_at DESC);
CREATE INDEX measurement_sensor_idx ON sensor_measurements (sensor_id, measured_at) INCLUDE (location_id);
SELECT create_distributed_table('sensor_measurements', 'sensor_id', colocate_with => 'none');

-- Moving a shard via logical replication creates the indexes that back a constraint
-- last. So, unlike on the other shards, measurement_key comes after the unique index
-- on the same columns on this one.
CREATE TABLE sensor_measurements_p2026_07 PARTITION OF sensor_measurements
FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');
SELECT min(shardid) AS shard_to_move
FROM pg_dist_shard_placement JOIN pg_dist_shard USING (shardid)
WHERE logicalrelid = 'sensor_measurements'::regclass AND nodeport = :worker_1_port \gset
SELECT citus_move_shard_placement(:shard_to_move, 'localhost', :worker_1_port, 'localhost', :worker_2_port, 'force_logical');
-- drop the old placements
CALL citus_cleanup_orphaned_resources();

-- the partition is a Postgres table, as in create_parent() of pg_partman
CREATE TABLE sensor_measurements_p2026_08 (LIKE sensor_measurements);
ALTER TABLE sensor_measurements ATTACH PARTITION sensor_measurements_p2026_08
FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');

-- the partition is already distributed
CREATE TABLE sensor_measurements_p2026_09 (LIKE sensor_measurements);
SELECT create_distributed_table('sensor_measurements_p2026_09', 'sensor_id', colocate_with => 'sensor_measurements');
ALTER TABLE sensor_measurements ATTACH PARTITION sensor_measurements_p2026_09
FOR VALUES FROM ('2026-09-01') TO ('2026-10-01');

-- there is a parallel query before, as in run_maintenance() of pg_partman, so it is
-- too late to switch to sequential execution
BEGIN;
SELECT max(measured_at) FROM sensor_measurements;
CREATE TABLE sensor_measurements_p2026_10 (LIKE sensor_measurements);
ALTER TABLE sensor_measurements ATTACH PARTITION sensor_measurements_p2026_10
FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
COMMIT;

-- switching to sequential execution after the parallel query does not help either, as
-- the transaction already uses multiple connections per node
CREATE TABLE sensor_measurements_p2026_11 (LIKE sensor_measurements);
SELECT create_distributed_table('sensor_measurements_p2026_11', 'sensor_id', colocate_with => 'sensor_measurements');
BEGIN;
SELECT max(measured_at) FROM sensor_measurements;
SET LOCAL citus.multi_shard_modify_mode TO 'sequential';
ALTER TABLE sensor_measurements ATTACH PARTITION sensor_measurements_p2026_11
FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
COMMIT;

-- the partition already has one of the indexes, and one that the parent does not have
CREATE TABLE sensor_measurements_p2026_12 (LIKE sensor_measurements);
CREATE INDEX my_sensor_idx ON sensor_measurements_p2026_12 (sensor_id, measured_at) INCLUDE (location_id);
CREATE INDEX only_on_partition_idx ON sensor_measurements_p2026_12 (measured_at);
ALTER TABLE sensor_measurements ATTACH PARTITION sensor_measurements_p2026_12
FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

-- the valid indexes of the partition shards, and the indexes that they are attached to
CREATE TEMPORARY TABLE indexes_on_shards AS
SELECT shard_index.*
FROM run_command_on_all_nodes($$
    SELECT coalesce(json_agg(row_to_json(shard_index)), '[]') FROM (
        SELECT indexrelid::regclass::text AS partition_index, inhparent::regclass::text AS parent_index
        FROM pg_index LEFT JOIN pg_inherits ON (inhrelid = indexrelid)
        WHERE indisvalid AND indrelid::regclass::text ~ '^attach_partition_long_index_names\.sensor_measurements_p2026_(08|09|10|11|12)_9088\d+$'
    ) shard_index
$$), json_to_recordset(result::json) AS shard_index(partition_index text, parent_index text);

-- what they should be according to the coordinator
CREATE TEMPORARY TABLE expected_indexes AS
SELECT shard_name(indexrelid::regclass, partition_shard.shardid) AS partition_index,
       shard_name(inhparent::regclass, parent_shard.shardid) AS parent_index
FROM pg_index LEFT JOIN pg_inherits ON (inhrelid = indexrelid)
JOIN pg_dist_shard partition_shard ON (partition_shard.logicalrelid = indrelid)
JOIN pg_dist_shard parent_shard ON (parent_shard.logicalrelid = 'sensor_measurements'::regclass AND
                                    parent_shard.shardminvalue = partition_shard.shardminvalue)
WHERE indrelid::regclass::text ~ '^sensor_measurements_p2026_(08|09|10|11|12)$';

-- (5 partitions * 5 indexes + only_on_partition_idx) * 32 shards, without any difference
SELECT count(*) FROM indexes_on_shards;
TABLE expected_indexes EXCEPT TABLE indexes_on_shards;
TABLE indexes_on_shards EXCEPT TABLE expected_indexes;

DROP SCHEMA attach_partition_long_index_names CASCADE;
