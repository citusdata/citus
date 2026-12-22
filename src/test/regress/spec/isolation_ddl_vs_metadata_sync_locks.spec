// The statements that need an AccessExclusiveLock on a distributed relation should wait
// for the running node operation before locking the relation. Otherwise, they could end up
// in a deadlock with it, because metadata sync first locks pg_dist_node and then the
// distributed relations.
//
// We cannot pause metadata sync in the middle. So, the first session explicitly acquires
// the locks that metadata sync does.

setup
{
	SET citus.shard_replication_factor TO 1;
	SET citus.shard_count TO 2;
	CREATE TABLE dist_table (id int PRIMARY KEY, value int);
	CREATE INDEX value_index ON dist_table (value);
	SELECT create_distributed_table('dist_table', 'id');
	CREATE POLICY old_policy ON dist_table USING (true);
	CREATE VIEW dist_view AS SELECT id FROM dist_table;
	CREATE TABLE partitioned_table (id int, day int) PARTITION BY RANGE (day);
	CREATE TABLE partition_default PARTITION OF partitioned_table DEFAULT;
	SELECT create_distributed_table('partitioned_table', 'id');
	CREATE TABLE local_table (id int);
}

teardown
{
	DROP TABLE IF EXISTS dist_table, partitioned_table, local_table CASCADE;
}

session "s1"

step "s1-begin"
{
	BEGIN;
}

step "s1-lock-nodes"
{
	LOCK TABLE pg_dist_node IN EXCLUSIVE MODE;
}

step "s1-lock-relations"
{
	LOCK TABLE dist_table, dist_view, partitioned_table IN ACCESS SHARE MODE;
}

step "s1-commit"
{
	COMMIT;
}

session "s2"

step "s2-begin"
{
	BEGIN;
}

step "s2-alter-table"
{
	ALTER TABLE dist_table ADD COLUMN new_column int;
}

step "s2-drop-table"
{
	DROP TABLE dist_table CASCADE;
}

step "s2-drop-index"
{
	DROP INDEX value_index;
}

step "s2-drop-policy"
{
	DROP POLICY old_policy ON dist_table;
}

step "s2-create-partition"
{
	CREATE TABLE new_partition PARTITION OF partitioned_table FOR VALUES FROM (1) TO (2);
}

step "s2-rename-view"
{
	ALTER VIEW dist_view RENAME TO renamed_view;
}

step "s2-truncate"
{
	TRUNCATE dist_table;
}

step "s2-truncate-partitioned-table"
{
	TRUNCATE partitioned_table;
}

step "s2-create-existing-partition"
{
	CREATE TABLE IF NOT EXISTS partition_default PARTITION OF partitioned_table DEFAULT;
}

step "s2-lock-table"
{
	LOCK TABLE dist_table IN ACCESS EXCLUSIVE MODE;
}

step "s2-lock-table-nowait"
{
	LOCK TABLE dist_table IN ACCESS EXCLUSIVE MODE NOWAIT;
}

step "s2-alter-local-table"
{
	ALTER TABLE local_table ADD COLUMN new_column int;
}

step "s2-commit"
{
	COMMIT;
}

session "s3"

step "s3-begin"
{
	BEGIN;
}

step "s3-lock-nodes"
{
	LOCK TABLE pg_dist_node IN EXCLUSIVE MODE;
}

step "s3-commit"
{
	COMMIT;
}

permutation "s1-begin" "s1-lock-nodes" "s2-alter-table" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-drop-table" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-drop-index" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-drop-policy" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-create-partition" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-rename-view" "s1-lock-relations" "s1-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-truncate" "s1-lock-relations" "s1-commit"

// the same in a transaction block
permutation "s1-begin" "s1-lock-nodes" "s2-begin" "s2-alter-local-table" "s2-alter-table" "s1-lock-relations" "s1-commit" "s2-commit"
permutation "s1-begin" "s1-lock-nodes" "s2-begin" "s2-lock-table" "s1-lock-relations" "s1-commit" "s2-alter-table" "s2-commit"

// The following statements never lock pg_dist_node. So, they should not wait if the node
// operation might be waiting for a lock that the transaction already holds.
permutation "s2-begin" "s2-truncate" "s1-begin" "s1-lock-nodes" "s2-truncate-partitioned-table" "s2-create-existing-partition" "s2-commit" "s1-commit"

// the statements on local tables, and the ones that should fail rather than wait, do not wait
permutation "s1-begin" "s1-lock-nodes" "s2-alter-local-table" "s2-begin" "s2-lock-table-nowait" "s2-commit" "s1-commit"

// a statement that waits for a query on the relation should not block node operations
permutation "s1-begin" "s1-lock-relations" "s2-alter-table" "s3-begin" "s3-lock-nodes" "s3-commit" "s1-commit"
