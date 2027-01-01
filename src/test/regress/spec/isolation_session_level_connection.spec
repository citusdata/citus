#include "isolation_mx_common.include.spec"

// The connection opened by start_session_level_connection_to_node should stay open
// across transactions, even if the connection cache settings say it should be closed.

setup
{
    CREATE TABLE session_level_connection(a int);
    SELECT create_distributed_table('session_level_connection', 'a');
}

teardown
{
    DROP TABLE session_level_connection;
}

session "s1"

step "s1-set-connection-lifetime"
{
    SET citus.max_cached_connection_lifetime TO 0;
}

step "s1-disable-connection-cache"
{
    SET citus.max_cached_conns_per_worker TO 0;
}

step "s1-start-session-level-connection"
{
    SELECT start_session_level_connection_to_node('localhost', 57637);
}

step "s1-begin-on-worker"
{
    SELECT run_commands_on_session_level_connection_to_node('BEGIN');
}

step "s1-insert-on-worker"
{
    SELECT run_commands_on_session_level_connection_to_node('INSERT INTO session_level_connection VALUES (1)');
}

step "s1-rollback-on-worker"
{
    SELECT run_commands_on_session_level_connection_to_node('ROLLBACK');
}

step "s1-stop-session-level-connection"
{
    SELECT stop_session_level_connection_to_node();
}

teardown
{
    RESET citus.max_cached_connection_lifetime;
    RESET citus.max_cached_conns_per_worker;
}

session "s2"

step "s2-select"
{
    SELECT * FROM session_level_connection;
}

permutation "s1-set-connection-lifetime" "s1-start-session-level-connection" "s1-begin-on-worker" "s1-insert-on-worker" "s1-rollback-on-worker" "s1-stop-session-level-connection" "s2-select"
permutation "s1-disable-connection-cache" "s1-start-session-level-connection" "s1-begin-on-worker" "s1-insert-on-worker" "s1-rollback-on-worker" "s1-stop-session-level-connection" "s2-select"
