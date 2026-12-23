// Nontransactional metadata sync releases its lock on a relation as soon as it generated
// the commands for it. Later, it needs to lock the relation again, e.g., to generate the
// commands for the views and the foreign keys. A DDL command that runs in between should
// not cause a deadlock, and its change should not get lost on the node that we sync.

setup
{
	SET citus.shard_replication_factor TO 1;
	SET citus.shard_count TO 2;
	CREATE TABLE first_table (id int PRIMARY KEY);
	SELECT create_distributed_table('first_table', 'id');

	-- metadata sync creates this one after first_table, because of the check constraint
	CREATE TABLE second_table (id int PRIMARY KEY REFERENCES first_table (id), CHECK (NULL::first_table IS NULL));
	SELECT create_distributed_table('second_table', 'id');
	CREATE VIEW dist_view AS SELECT id FROM first_table;
}

teardown
{
	DROP TABLE first_table, second_table CASCADE;
}

session "s1"

step "s1-set-nontransactional-mode"
{
	SET citus.metadata_sync_mode TO 'nontransactional';
}

step "s1-sync-metadata"
{
	SELECT start_metadata_sync_to_node('localhost', 57638);
}

session "s2"

step "s2-begin"
{
	BEGIN;
}

// only on the coordinator, so that metadata sync can drop the table on the worker
step "s2-lock-second-table"
{
	SET LOCAL citus.enable_ddl_propagation TO off;
	LOCK TABLE second_table IN ACCESS EXCLUSIVE MODE;
}

step "s2-commit"
{
	COMMIT;
}

session "s3"

step "s3-view-locks"
{
	SELECT relation::regclass, mode FROM pg_locks WHERE relation = 'first_table'::regclass;
}

step "s3-alter-first-table"
{
	ALTER TABLE first_table ADD COLUMN new_column int;
}

step "s3-view-columns"
{
	SELECT nodeport, result FROM run_command_on_workers($$
		SELECT string_agg(attname, ', ' ORDER BY attnum) FROM pg_attribute
		WHERE attrelid = 'first_table'::regclass AND attnum > 0
	$$) ORDER BY nodeport;
}

permutation "s2-begin" "s2-lock-second-table" "s1-set-nontransactional-mode" "s1-sync-metadata" "s3-view-locks" "s3-alter-first-table" "s2-commit" "s3-view-columns"
