"""Tests how hot standbys and read replicas learn the loaded Citus versions of
the nodes that they read from, and how nodes that become primaries announce
their own version.

citus_minimum_cluster_version() is answered from a node-local map that the
maintenance daemons fill by calling citus_internal.exchange_node_version() on
each other. A node records the versions that it gets back from its peers. It
does not record the version that a peer announces, but if it differs from the
one that it has for the endpoint that its pg_dist_node lists for the announced
node ID, it looks the version up there again. The pg_regress test
cluster_version covers the rest; these tests need standbys, promotions,
restarts, changes of server settings, nodes that do not respond and more
peers than a node rechecks per iteration.
"""

import os
import re
import signal
import socket
import time

import pytest
from common import Postgres, run

VERSION_QUERY = "SELECT citus_minimum_cluster_version()"
LOCAL_VERSION_QUERY = """
    SELECT format('%s.%s.%s', citus_version_num() / 10000,
                  citus_version_num() / 100 % 100, citus_version_num() % 100)
"""
STALE_VERSION = 140003
STALE_VERSION_TEXT = "14.0.3"

# a read replica is a follower cluster, whose nodes read from the secondaries of
# their cluster
REPLICA_SETTINGS = (
    "citus.use_secondary_nodes = 'always'",
    "citus.cluster_name = 'replica'",
)
PRIMARIES_OPTIONS = "-c citus.use_secondary_nodes=never -c citus.cluster_name=default"


def wait_until(node, query, expected, params=None, timeout=60, **kwargs):
    """Runs query on node until it returns expected

    The maintenance daemons exchange versions every 2 seconds, so this waits
    longer than poll_query_until.
    """
    deadline = time.monotonic() + timeout
    while True:
        result = node.sql_value(query, params, allow_empty_result=True, **kwargs)
        if result == expected:
            return

        assert time.monotonic() < deadline, f"{query} returned {result}"
        time.sleep(0.1)


def create_planting_function(node):
    """Creates set_node_citus_version(), a test-only function that records a
    version for an endpoint as if node had looked it up there"""
    node.sql("""
        CREATE FUNCTION set_node_citus_version(node_name text, node_port int,
                                               citus_version int)
            RETURNS void LANGUAGE C STRICT
            AS 'citus', $$set_node_citus_version$$
    """)


def plant_version(node, peer, version):
    """Makes node have version for the endpoint of peer"""
    node.sql(
        "SELECT set_node_citus_version(%s, %s, %s)", (peer.host, peer.port, version)
    )


def create_version_map_function(node):
    """Creates node_version_map(), a test-only function that lists the version
    map of node"""
    node.sql("""
        CREATE FUNCTION node_version_map(OUT database_oid oid, OUT node_name text,
                                         OUT node_port int, OUT citus_version int,
                                         OUT recorded_at timestamptz)
            RETURNS SETOF record LANGUAGE C STRICT
            AS 'citus', $$node_version_map$$
    """)


def set_recheck_interval(node, interval):
    """Sets how often node rechecks the versions it knows, and waits until new
    connections use the new interval"""
    node.configure(f"citus.cluster_version_recheck_interval = '{interval}'")
    node.reload()
    wait_until(node, "SHOW citus.cluster_version_recheck_interval", interval)


def disable_rechecks(node):
    """Keeps node from rechecking the versions it knows"""
    set_recheck_interval(node, "-1")


def restart_maintenance_daemon(node):
    """Terminates the maintenance daemon of the database of node, and waits
    until another one runs"""
    daemon_query = """
        SELECT pid FROM pg_stat_activity
        WHERE application_name = 'Citus Maintenance Daemon'
          AND datname = current_database()
    """
    old_pid = node.sql_value(daemon_query)

    # psycopg passes a PID below 32768 as smallint, for which PostgreSQL's
    # integer pg_terminate_backend() and the bigint one of Citus match equally
    node.sql("SELECT pg_terminate_backend(%s::int)", (old_pid,))
    wait_until(node, f"SELECT EXISTS ({daemon_query} AND pid <> %s)", True, (old_pid,))


def create_standby(primary, pgdata, settings=()):
    """Creates a hot standby of primary in pgdata with the given settings, and
    starts it"""
    primary.nossl_access("replication", "trust")
    primary.reload()
    run(
        f"pg_basebackup --pgdata {pgdata} --write-recovery-conf --wal-method stream"
        " --checkpoint fast --no-sync --dbname"
        f" 'host={primary.host} port={primary.port} user={primary.user} sslmode=disable'"
    )

    standby = Postgres(pgdata)
    with standby.conf_path.open(mode="a") as pgconf:
        for setting in settings:
            pgconf.write(f"{setting}\n")

    standby.start()
    return standby


def test_standby_learns_versions(cluster_factory, tmp_path):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    local_version_num = coord.sql_value("SELECT citus_version_num()")

    # the standby copies the settings of the worker, so create it first
    standby = create_standby(worker, tmp_path / "standby")
    try:
        wait_until(coord, VERSION_QUERY, local_version)
        disable_rechecks(coord)
        disable_rechecks(worker)
        create_planting_function(coord)

        # A standby only knows the node ID of its primary, so it announces node
        # ID 0, which its peers ignore. Otherwise, the coordinator would look up
        # the version of the worker again, which corrects this stale version.
        plant_version(coord, worker, STALE_VERSION)
        wait_until(standby, VERSION_QUERY, local_version)
        assert coord.sql_value(VERSION_QUERY) == STALE_VERSION_TEXT
        plant_version(coord, worker, local_version_num)

        # nobody announces themselves to a standby, so without rechecks it
        # cannot keep what it learned current, and does not use it; 0 turns
        # the rechecks off just like -1
        for interval in ("-1", "0"):
            set_recheck_interval(standby, interval)
            assert standby.sql_value(VERSION_QUERY) is None
        standby.sql("ALTER SYSTEM RESET citus.cluster_version_recheck_interval")
        standby.reload()
        wait_until(standby, VERSION_QUERY, local_version)
    finally:
        standby.cleanup()


def test_read_replica_versions(cluster_factory, tmp_path):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    local_version_num = coord.sql_value("SELECT citus_version_num()")
    wait_until(coord, VERSION_QUERY, local_version)
    create_planting_function(coord)
    create_version_map_function(coord)

    # The read replica has a standby of every node. Its worker is a secondary
    # of its cluster, and the configuration of its coordinator makes it read
    # from the secondaries of that cluster.
    worker_replica = create_standby(worker, tmp_path / "worker_replica")
    coord.sql(
        "SELECT citus_add_secondary_node(%s, %s, %s, %s, nodecluster => 'replica')",
        (worker_replica.host, worker_replica.port, worker.host, worker.port),
    )
    coord_replica = None
    try:
        coord_replica = create_standby(
            coord, tmp_path / "coord_replica", REPLICA_SETTINGS
        )
        coord_replica.schema = coord.schema

        # the maintenance daemon of the replica's coordinator tracks the nodes
        # that it reads from, so the minimum covers the replica's worker
        wait_until(coord_replica, VERSION_QUERY, local_version)
        plant_version(coord_replica, worker_replica, STALE_VERSION)
        assert coord_replica.sql_value(VERSION_QUERY) == STALE_VERSION_TEXT
        plant_version(coord_replica, worker_replica, local_version_num)

        # a connection that reads from other nodes than the configuration of
        # its server selects gets NULL, since their versions are not tracked
        assert coord_replica.sql_value(VERSION_QUERY, options=PRIMARIES_OPTIONS) is None

        # the primaries never call the nodes of the replica
        replica_entries_query = (
            "SELECT count(*) FROM node_version_map() WHERE node_port IN (%s, %s)"
        )
        replica_ports = (worker_replica.port, coord_replica.port)
        assert coord.sql_value(replica_entries_query, replica_ports) == 0
    finally:
        if coord_replica is not None:
            coord_replica.cleanup()
        coord.sql(
            "SELECT citus_remove_node(%s, %s)",
            (worker_replica.host, worker_replica.port),
        )
        worker_replica.cleanup()


@pytest.mark.parametrize("restart_daemon", [False, True])
def test_promoted_standby_announces_itself(cluster_factory, tmp_path, restart_daemon):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)

    standby = create_standby(worker, tmp_path / "standby")
    worker_stopped = False
    try:
        wait_until(coord, VERSION_QUERY, local_version)
        disable_rechecks(coord)
        create_planting_function(coord)

        # the standby takes over the address of the worker, for which the
        # coordinator has a stale version
        worker.stop()
        worker_stopped = True
        standby.stop()
        auto_conf = standby.pgdata / "postgresql.auto.conf"
        auto_conf.write_text(
            "".join(
                line
                for line in auto_conf.read_text().splitlines(keepends=True)
                if not line.startswith("primary_conninfo")
            )
        )
        plant_version(coord, worker, STALE_VERSION)
        standby.port = worker.port
        standby.start()

        # in recovery, the standby announces node ID 0, which is ignored
        wait_until(standby, VERSION_QUERY, local_version)
        assert coord.sql_value(VERSION_QUERY) == STALE_VERSION_TEXT

        # Once promoted, it forgets what it learned in recovery, so it exchanges
        # versions with every peer, announcing the node ID of the worker. Its
        # version differs from the stale one, so the coordinator looks up the
        # version at the endpoint of the worker again.
        if restart_daemon:
            # The versions remember that they were learned in recovery, so this
            # also happens if the maintenance daemon that runs after the
            # promotion did not run in recovery, e.g. because it restarted right
            # after the promotion. Restart it while the tracking is off.
            standby.configure("citus.enable_cluster_version_tracking = off")
            standby.reload()
            wait_until(standby, "SHOW citus.enable_cluster_version_tracking", "off")
            restart_maintenance_daemon(standby)
        standby.sql("SELECT pg_promote()")
        if restart_daemon:
            standby.sql("ALTER SYSTEM RESET citus.enable_cluster_version_tracking")
            standby.reload()
        wait_until(coord, VERSION_QUERY, local_version)

        # a node that restarts starts with an empty map, so it announces itself
        # to every peer too
        standby.stop()
        plant_version(coord, worker, STALE_VERSION)
        worker.start()
        worker_stopped = False
        wait_until(coord, VERSION_QUERY, local_version)
    finally:
        standby.cleanup()
        if worker_stopped:
            worker.start()


def test_promoted_clone_versions(cluster_factory, tmp_path):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    active_primaries_query = (
        "SELECT count(*) FROM pg_dist_node WHERE isactive AND noderole = 'primary'"
    )

    # as the comment of citus_promote_clone_and_rebalance() recommends, keep the
    # maintenance daemon of the clone from acting as the worker meanwhile
    clone = create_standby(
        worker,
        tmp_path / "clone",
        settings=[
            "citus.recover_2pc_interval = -1",
            "citus.defer_shard_delete_interval = -1",
            "citus.background_task_queue_interval = -1",
        ],
    )
    clone_registered = False
    clone_promoted = False
    try:
        wait_until(coord, VERSION_QUERY, local_version)

        # a registered clone is not an active primary, so it does not take part
        # in the minimum
        clone_node_id = coord.sql_value(
            "SELECT citus_add_clone_node(%s, %s, %s, %s)",
            (clone.host, clone.port, worker.host, worker.port),
        )
        clone_registered = True
        assert coord.sql_value(VERSION_QUERY) == local_version

        # Until the promotion gives the clone an identity of its own, the clone
        # announces the node ID of the worker. The other nodes do not record
        # announced versions, so they cannot take the version of the clone for
        # the one of the worker, and once the clone is an active primary, they
        # look its version up at its own endpoint.
        coord.sql("SELECT citus_promote_clone_and_rebalance(%s)", (clone_node_id,))
        clone_promoted = True
        for node in (coord, worker, clone):
            wait_until(node, active_primaries_query, 3)
            wait_until(node, VERSION_QUERY, local_version)
    finally:
        if clone_promoted:
            coord.sql("SELECT citus_remove_node(%s, %s)", (clone.host, clone.port))
        elif clone_registered:
            coord.sql(
                "SELECT citus_remove_clone_node(%s, %s)", (clone.host, clone.port)
            )
        clone.cleanup()


def test_tracking_can_be_turned_off(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    map_entries_query = """
        SELECT count(*) FROM node_version_map()
        WHERE database_oid = (SELECT oid FROM pg_database
                              WHERE datname = current_database())
    """
    daemon_query = """
        SELECT count(*) FROM pg_stat_activity
        WHERE application_name = 'Citus Maintenance Daemon'
          AND datname = current_database()
    """

    wait_until(coord, VERSION_QUERY, local_version)
    create_version_map_function(coord)

    # nothing keeps the versions learned before current while tracking is off,
    # so they are not used
    coord.configure("citus.enable_cluster_version_tracking = off")
    coord.reload()
    wait_until(coord, "SHOW citus.enable_cluster_version_tracking", "off")
    assert coord.sql_value(VERSION_QUERY) is None

    # the maintenance daemon does not call other nodes either, so after a
    # restart, which empties the version map, it learns nothing
    coord.restart()
    wait_until(coord, daemon_query, 1)
    time.sleep(3)  # longer than an iteration of the maintenance daemon
    assert coord.sql_value(map_entries_query) == 0

    # once tracking is back on, the daemon looks the versions up again
    coord.sql("ALTER SYSTEM RESET citus.enable_cluster_version_tracking")
    coord.reload()
    wait_until(coord, VERSION_QUERY, local_version)


def test_zero_recheck_interval_disables_rechecks(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)

    # Wait until the worker knows the version of the coordinator too, so that
    # it does not call the coordinator anymore. The coordinator would then
    # look up the version of the worker again, which corrects the stale
    # version below.
    wait_until(coord, VERSION_QUERY, local_version)
    wait_until(worker, VERSION_QUERY, local_version)
    create_planting_function(coord)

    # like for the other intervals of the maintenance daemon, 0 turns the
    # rechecks off, instead of rechecking the peers on every iteration
    set_recheck_interval(coord, "0")
    plant_version(coord, worker, STALE_VERSION)
    time.sleep(3)  # longer than an iteration of the maintenance daemon
    assert coord.sql_value(VERSION_QUERY) == STALE_VERSION_TEXT


def can_listen_on(addresses):
    """Returns whether this machine can listen on all of addresses: Linux
    routes all of 127.0.0.0/8 to the loopback interface, macOS only 127.0.0.1"""
    for address in addresses:
        with socket.socket() as sock:
            try:
                sock.bind((address, 0))
            except OSError:
                return False
    return True


def test_rechecks_reach_every_peer(cluster_factory):
    peer_hosts = [f"127.0.0.{i}" for i in range(2, 22)]
    if not can_listen_on(peer_hosts):
        pytest.skip("cannot listen on loopback addresses other than 127.0.0.1")

    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    confirmed_since_query = """
        SELECT count(*) FROM citus_node_versions()
        WHERE nodeport = %s AND last_confirmed > %s
    """

    # The worker also answers at 20 more loopback addresses, under which the
    # coordinator lists it as further primaries, so that the coordinator has
    # 21 peers that answer, more than the 16 (MAX_RECHECKS_PER_ITERATION) that
    # it rechecks per iteration. They are inserted directly, since
    # citus_add_node() would set the worker up again for each of them. Since
    # they are all the same server, 2PC recovery, which aborts the prepared
    # transactions on a node that the coordinator has no record of for the
    # group of the node, is turned off.
    listen_addresses = ", ".join([worker.host] + peer_hosts)
    worker.configure(f"listen_addresses = '{listen_addresses}'")
    worker.restart()
    coord.configure("citus.recover_2pc_interval = -1")
    set_recheck_interval(coord, "1s")
    coord.sql(
        """
        INSERT INTO pg_dist_node (nodename, nodeport, groupid, noderole, isactive,
                                  hasmetadata, metadatasynced, shouldhaveshards)
        SELECT host, %s, 1000 + ordinality, 'primary', true, false, false, false
        FROM unnest(%s::text[]) WITH ORDINALITY AS peer(host)
        """,
        (worker.port, peer_hosts),
    )
    try:
        wait_until(coord, VERSION_QUERY, local_version)

        # With an interval of a second, every peer is due for a recheck on
        # every iteration of the maintenance daemon, which comes every 2
        # seconds. The node list comes in the same order on every iteration,
        # so if the daemon rechecked the first peers in it that are due, the
        # same 16 would be rechecked on every iteration, and the other 5
        # never. Rechecking the peers whose versions were confirmed longest
        # ago instead reaches every peer within a few iterations.
        start = coord.sql_value("SELECT now()")
        wait_until(
            coord,
            confirmed_since_query,
            len(peer_hosts) + 1,
            (worker.port, start),
            timeout=30,
        )
    finally:
        coord.sql("DELETE FROM pg_dist_node WHERE nodename = ANY(%s)", (peer_hosts,))


def rename_exchange_function(node, old_name, new_name):
    """Renames citus_internal.exchange_node_version() on node, e.g. to make it
    look like a node that runs an older Citus version"""
    with node.cur() as cur:
        cur.execute("SET citus.enable_ddl_propagation TO off")
        cur.execute(
            f"ALTER FUNCTION citus_internal.{old_name}(int, int) RENAME TO {new_name}"
        )


@pytest.mark.parametrize("lookup", ["announcement", "recheck"])
def test_peer_without_exchange_function(cluster_factory, lookup):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    worker_id = coord.sql_value(
        "SELECT nodeid FROM pg_dist_node WHERE nodeport = %s", (worker.port,)
    )
    wait_until(coord, VERSION_QUERY, local_version)
    if lookup == "recheck":
        # Keep the worker from calling the coordinator: an announcement would
        # make the coordinator look up the version of the worker again, rather
        # than recheck it.
        wait_until(worker, VERSION_QUERY, local_version)
        disable_rechecks(worker)
        create_planting_function(coord)

    # A peer that runs an older Citus version, e.g. during an upgrade or after
    # a rollback, does not have the exchange function. Calling it there would
    # log an error on every attempt, so the coordinator checks first whether
    # the peer has the function.
    rename_exchange_function(worker, "exchange_node_version", "hidden_exchange")
    try:
        worker.configure("log_statement = 'all'")
        worker.reload()
        wait_until(worker, "SHOW log_statement", "all")
        with worker.log_handle() as log:
            if lookup == "announcement":
                # an announcement of another version makes the coordinator
                # look up the version of the worker again
                coord.sql(
                    "SELECT citus_internal.exchange_node_version(%s::int, %s::int)",
                    (worker_id, STALE_VERSION),
                )
            else:
                # A recheck of a peer that lost the function, e.g. because it
                # was rolled back to an older Citus version, forgets the version
                # known before, which can be higher than the one the peer runs
                # now. A planted version shows whether the coordinator keeps it.
                plant_version(coord, worker, STALE_VERSION)
                set_recheck_interval(coord, "1s")

            # wait for the first attempt and the retry 5 seconds later
            worker_log = ""
            deadline = time.monotonic() + 60
            while (
                len(re.findall(r"statement: .*exchange_node_version", worker_log)) < 2
            ):
                assert time.monotonic() < deadline, worker_log
                time.sleep(0.1)
                worker_log += log.read()

        assert (
            "exchange_node_version(integer, integer) does not exist" not in worker_log
        )
        assert coord.sql_value(VERSION_QUERY) is None
    finally:
        rename_exchange_function(worker, "hidden_exchange", "exchange_node_version")
        worker.sql("ALTER SYSTEM RESET log_statement")
        worker.reload()

    # once the worker has the function, a retry learns its version
    wait_until(coord, VERSION_QUERY, local_version)


def test_peer_in_the_middle_of_an_upgrade(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    extension_version = worker.sql_value(
        "SELECT extversion FROM pg_extension WHERE extname = 'citus'"
    )
    set_extension_version = (
        "UPDATE pg_extension SET extversion = %s WHERE extname = 'citus'"
    )
    exchange_call_pattern = re.compile(
        r"statement: SELECT citus_internal\.exchange_node_version\("
    )
    wait_until(coord, VERSION_QUERY, local_version)

    # In the middle of an upgrade to a new major version, until ALTER EXTENSION
    # citus UPDATE runs, the loaded Citus version of a node does not match the
    # version of its extension, and Citus functions raise an error in its new
    # sessions. A worker that restarts while its extension claims to have the
    # next major version gets there.
    next_major_version = f"{int(extension_version.split('.')[0]) + 1}.0-1"
    worker.configure("log_statement = 'all'")
    worker.sql(set_extension_version, (next_major_version,))
    try:
        worker.restart()
        with worker.log_handle() as log:
            # the version of the worker is older than a second, so the
            # coordinator rechecks it in the next iteration of its maintenance
            # daemon, and retries 5 seconds later
            set_recheck_interval(coord, "1s")

            worker_log = ""
            deadline = time.monotonic() + 60
            while len(exchange_call_pattern.findall(worker_log)) < 2:
                assert time.monotonic() < deadline, worker_log
                time.sleep(0.1)
                worker_log += log.read()

        # The other nodes call the exchange function on their own, so rather
        # than raise an error on every attempt, like other Citus functions do,
        # it returns no version, and the coordinator forgets the version that it
        # had for the worker.
        assert "loaded Citus library version differs" not in worker_log, worker_log
        assert coord.sql_value(VERSION_QUERY) is None
    finally:
        worker.sql(set_extension_version, (extension_version,))

    # once the upgrade is finished, a retry learns the version of the worker
    wait_until(coord, VERSION_QUERY, local_version)


def test_peer_with_locked_node_metadata(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    recorded_at_query = """
        SELECT recorded_at FROM node_version_map()
        WHERE node_port = %s
          AND database_oid = (SELECT oid FROM pg_database
                              WHERE datname = current_database())
    """
    wait_until(coord, VERSION_QUERY, local_version)
    create_version_map_function(coord)

    # While an ACCESS EXCLUSIVE lock on pg_dist_node is held or waited for, e.g.
    # by a VACUUM FULL that waits for a long transaction, lookups in the node
    # metadata wait, and so would queries of this test that start on the worker.
    # The exchange function does not wait for the lock, but skips the check of
    # the announced version, since the maintenance daemons of the other nodes
    # wait for its answers without a time limit. The coordinator thus keeps
    # rechecking the worker, which refreshes the version that it has for it.
    with worker.cur(autocommit=False) as locker:
        locker.execute("LOCK TABLE pg_dist_node IN ACCESS EXCLUSIVE MODE")
        set_recheck_interval(coord, "1s")

        # the first refresh might come from a call that the lock waited for,
        # the second one comes from a call that started while the lock was held
        for _ in range(2):
            recorded_at = coord.sql_value(recorded_at_query, (worker.port,))
            wait_until(
                coord,
                f"SELECT ({recorded_at_query}) > %s",
                True,
                (worker.port, recorded_at),
            )


def test_primary_with_secondary_in_its_group(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    secondary_port = 9998
    reports_own_version_query = """
        SELECT citus_version IS NOT NULL AND last_confirmed IS NULL
        FROM citus_node_versions() WHERE nodeport = %s
    """
    wait_until(coord, VERSION_QUERY, local_version)
    wait_until(worker, VERSION_QUERY, local_version)

    # A secondary that citus_add_secondary_node() adds to the cluster of its
    # primary shares the group of the primary. Once an update moves the row of
    # the primary behind the row of the secondary in pg_dist_node,
    # GetLocalNodeId() returns the secondary on the primary, since it returns
    # the first active node of the local group. No server needs to answer at
    # the endpoint of the secondary, since the primaries do not read from it.
    coord.sql(
        "SELECT citus_add_secondary_node(%s, %s, %s, %s)",
        (worker.host, secondary_port, worker.host, worker.port),
    )
    try:
        coord.sql(
            "SELECT citus_set_node_property(%s, %s, 'shouldhaveshards', false)",
            (worker.host, worker.port),
        )

        # the worker still recognizes itself as the primary of its group, so it
        # reports its own version rather than looking it up at its own endpoint
        assert worker.sql_value(reports_own_version_query, (worker.port,))

        # It also announces its own node ID: while the coordinator does not
        # recheck the version that it has for the worker, the rechecks of the
        # worker, which announce its version, make the coordinator look up the
        # version of the worker again, rather than keep an older one.
        create_planting_function(coord)
        disable_rechecks(coord)
        plant_version(coord, worker, STALE_VERSION)
        assert coord.sql_value(VERSION_QUERY) == STALE_VERSION_TEXT
        set_recheck_interval(worker, "1s")
        wait_until(coord, VERSION_QUERY, local_version)
    finally:
        coord.sql("SELECT citus_remove_node(%s, %s)", (worker.host, secondary_port))
        coord.sql(
            "SELECT citus_set_node_property(%s, %s, 'shouldhaveshards', true)",
            (worker.host, worker.port),
        )


def test_unreachable_peer_keeps_its_version(cluster_factory):
    cluster = cluster_factory(1)
    coord = cluster.coordinator
    worker = cluster.workers[0]
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    wait_until(coord, VERSION_QUERY, local_version)

    # A recheck that cannot reach a peer, e.g. while it restarts, keeps the
    # version known before: queries cannot reach the peer either, and once it
    # is back, a retry checks it. The version of the worker is older than a
    # second, so the coordinator rechecks it in the next iteration of its
    # maintenance daemon, and retries 5 seconds later.
    worker.stop()
    try:
        set_recheck_interval(coord, "1s")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert coord.sql_value(VERSION_QUERY) == local_version
            time.sleep(0.2)
    finally:
        worker.start()


def postmaster_pid(node):
    """Returns the PID of the postmaster of node"""
    with (node.pgdata / "postmaster.pid").open() as f:
        return int(f.readline())


def test_unresponsive_peers_time_out_together(cluster_factory):
    cluster = cluster_factory(2)
    coord = cluster.coordinator
    local_version = coord.sql_value(LOCAL_VERSION_QUERY)
    daemon_query = """
        SELECT count(*) FROM pg_stat_activity
        WHERE application_name = 'Citus Maintenance Daemon'
          AND datname = current_database()
    """
    timeout_pattern = re.compile(
        r"^(\d+\.\d+) WARNING:  could not establish connection after 3000 ms$",
        re.MULTILINE,
    )
    wait_until(coord, VERSION_QUERY, local_version)

    # Connection attempts to a node whose postmaster is stopped hang, like those
    # to a node whose machine is off, until citus.node_connection_timeout. The
    # other tasks of the maintenance daemon that connect to the workers are
    # turned off, so that only the exchanges hang, and shard cleanup wakes the
    # daemon up every 200 ms, so that it retries as soon as it may. The log
    # lines start with their time.
    coord.configure(
        "citus.node_connection_timeout = '3s'",
        "citus.distributed_deadlock_detection_factor = -1",
        "citus.recover_2pc_interval = -1",
        "citus.defer_shard_delete_interval = '200ms'",
        "log_line_prefix = '%n '",
    )

    # a restart empties the version map, so the maintenance daemon calls both
    # workers in its first iteration
    coord.stop()
    worker_pids = [postmaster_pid(worker) for worker in cluster.workers]
    for pid in worker_pids:
        os.kill(pid, signal.SIGSTOP)
    try:
        with coord.log_handle() as log:
            coord.start()
            wait_until(coord, daemon_query, 1)

            coord_log = ""
            timeout_times = []
            deadline = time.monotonic() + 60
            while len(timeout_times) < 2:
                assert time.monotonic() < deadline, coord_log
                time.sleep(0.1)
                coord_log += log.read()
                timeout_times = [float(t) for t in timeout_pattern.findall(coord_log)]
    finally:
        for pid in worker_pids:
            os.kill(pid, signal.SIGCONT)

    # The daemon establishes the connections to both workers at the same time,
    # so they time out together rather than one after the other, 3 seconds
    # apart. It retries them 5 seconds after that, rather than 5 seconds after
    # the iteration started, of which the timeout used up 3 seconds.
    assert timeout_times[1] - timeout_times[0] >= 7.9, coord_log

    # once the workers answer again, a retry learns their versions
    wait_until(coord, VERSION_QUERY, local_version)
