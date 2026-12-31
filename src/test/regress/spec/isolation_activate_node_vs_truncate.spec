// Activating a disabled node locks the metadata of the shards of the reference tables. It
// should lock the relations before that, as the other commands do. Otherwise, it could end
// up in a deadlock with them, as in the following case.
//
// The test expects to have zero nodes in pg_dist_node at the beginning.

setup
{
	SELECT 1 FROM citus_add_node('localhost', 57637);
	SELECT 1 FROM citus_add_node('localhost', 57638);
}

setup
{
	CREATE TABLE ref_table (id int);
	SELECT create_reference_table('ref_table');
}

setup
{
	SELECT 1 FROM citus_disable_node('localhost', 57638, synchronous:=true);
}

teardown
{
	DROP TABLE ref_table;
	SELECT citus_remove_node(nodename, nodeport) FROM pg_dist_node;
}

session "s1"

step "s1-set-nontransactional-mode"
{
	SET citus.metadata_sync_mode TO 'nontransactional';
}

step "s1-activate-node"
{
	SELECT 1 FROM citus_activate_node('localhost', 57638);
}

session "s2"

step "s2-begin"
{
	BEGIN;
}

step "s2-lock-table"
{
	LOCK TABLE ref_table IN ACCESS EXCLUSIVE MODE;
}

step "s2-truncate"
{
	TRUNCATE ref_table;
}

step "s2-commit"
{
	COMMIT;
}

permutation "s2-begin" "s2-lock-table" "s1-activate-node" "s2-truncate" "s2-commit"
permutation "s1-set-nontransactional-mode" "s2-begin" "s2-lock-table" "s1-activate-node" "s2-truncate" "s2-commit"
