/*-------------------------------------------------------------------------
 *
 * cluster_version.c
 *
 * Tracks the Citus version running across the whole cluster without any
 * catalog changes.
 *
 * Every node keeps a node-local shared-memory map of its peers' loaded Citus
 * versions, keyed by the (hostname, port) under which pg_dist_node of a given
 * database lists them. Keying by endpoint rather than nodeId means that when
 * citus_update_node() points a nodeId at another server, that server stays
 * unknown until its own version is learned instead of inheriting the old one.
 *
 * On every iteration, each database's maintenance daemon compares the map with
 * the active nodes in pg_dist_node that this node reads from, and calls
 * citus_internal.exchange_node_version() on every peer that has no entry. The
 * call announces our version, and returns the peer's version, which we record.
 * A peer has no entry after it is added, after its endpoint changes, after
 * this node restarts (the map starts empty), or after it announced a version
 * that differs from its entry. A failed exchange is retried with a backoff.
 * Since this compares state instead of reacting to invalidation events, no
 * change can be missed. A node's loaded version only changes when it restarts,
 * after which its empty map makes it announce its new version to every peer in
 * its pg_dist_node right away.
 *
 * Before calling a peer, the daemon checks that the peer has the exchange
 * function, since calling it on a peer that runs an older Citus version, e.g.
 * during an upgrade or after a rollback, would log an error there on every
 * attempt. For the same reason, the function returns NULL rather than raise an
 * error while the loaded Citus version of its node does not match the version
 * of its extension, e.g. in the middle of an upgrade to a new major version. A
 * peer that answers without reporting its version, e.g. because it does not
 * have the function, loses its entry, since the version known before can be
 * higher than the one it runs now. A peer that cannot be reached keeps
 * its entry: queries cannot reach it either, and a retry checks it once it is
 * back.
 *
 * A node only records versions that it looked up at a peer's endpoint itself.
 * An announced version is not recorded, since another server can announce the
 * node ID of the peer, e.g. a clone that is being promoted; if it differs from
 * the version that the receiver has, the receiver looks up the version at the
 * endpoint again. See CheckAnnouncedNodeCitusVersion(). A receiver that cannot
 * lock pg_dist_node right away skips this check rather than hold up the daemon
 * of the sender, and relies on its rechecks instead.
 *
 * Announcements cannot reach every node, though: a node that is not listed in
 * a peer's pg_dist_node (e.g. a coordinator that was never added to the
 * metadata) never hears from that peer; a node that restarts with a Citus
 * version without the exchange function, e.g. after a rollback, cannot
 * announce itself; and a different server can start answering at an address
 * without restarting. Therefore, the daemon also rechecks the version of every
 * known peer once it is older than citus.cluster_version_recheck_interval,
 * which bounds how long the version of a peer that can be reached can stay
 * stale. It rechecks at most MAX_RECHECKS_PER_ITERATION peers per iteration,
 * those whose versions were confirmed longest ago, so that every peer gets its
 * turn. Since an announcement of an unchanged version refreshes the
 * receiver's entry, usually only one node of a pair rechecks the other.
 *
 * Exchanges borrow an idle connection that the daemon already holds to the
 * peer (deadlock detection keeps one to every node by default), and otherwise
 * use a connection that is closed right after the exchange. The daemon
 * establishes the connections to all peers that it calls in an iteration at
 * the same time, like deadlock detection, so that peers whose connection
 * attempts hang, e.g. because their machine is off, hold it up for at most
 * citus.node_connection_timeout in total rather than for that long each.
 *
 * Hot standbys only learn the versions of the nodes that they read from,
 * announcing node ID 0 so that peers ignore them rather than check them against
 * the version of their primary, and only while rechecks are enabled, since
 * nobody announces to a standby. A standby that gets promoted forgets what it
 * learned, so that it announces itself to every peer. The entries remember that
 * they were learned in recovery, so this also happens if the maintenance daemon
 * restarts right after the promotion.
 *
 * citus_minimum_cluster_version() then derives the cluster-wide minimum from the
 * local map with no fan-out, as text, and citus_minimum_cluster_version_num()
 * as a number encoded like citus_version_num(), which compares correctly. The
 * versions are those of the loaded Citus libraries, which can be one minor
 * version ahead of the installed extension until ALTER EXTENSION citus UPDATE
 * runs on a node, so a node can report a version whose SQL objects, e.g. new
 * functions, it does not have yet. Both functions cover the nodes that the
 * queries of the connection read from: the primaries, or on the nodes of a
 * follower cluster that serves as a read replica, which set
 * citus.use_secondary_nodes to 'always' and citus.cluster_name in their
 * configuration, the secondaries of that cluster.
 * The daemon tracks the nodes that its server reads from, the same ones. They
 * return NULL while the version of any of these nodes is not known, so that a
 * non-NULL result covers all of them, and on connections that read from other
 * nodes by setting citus.use_secondary_nodes or citus.cluster_name themselves.
 * C code checks a required version with CitusClusterVersionAtLeast(), which is
 * false in the same cases. CitusMinimumClusterVersionNum() only reports them in
 * its allKnown argument, and otherwise returns the minimum of the versions that
 * are known. citus_node_versions() lists these nodes with the version that this
 * node knows for each and when it was last confirmed, so that operators can see
 * which node is not known.
 *
 * citus.enable_cluster_version_tracking turns the tracking off: the daemon
 * then does not contact other nodes for it, and both functions return NULL
 * while there are other nodes that the queries read from. The node still
 * answers the exchanges of its peers. The test harnesses turn it off for
 * isolation and failure tests, like the other daemon tasks that connect to
 * other nodes.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "fmgr.h"
#include "libpq-fe.h"
#include "miscadmin.h"

#include "access/xlog.h"
#include "common/hashfn.h"
#include "common/pg_prng.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "citus_version.h"
#include "pg_version_compat.h"

#include "distributed/backend_data.h"
#include "distributed/cluster_version.h"
#include "distributed/connection_management.h"
#include "distributed/listutils.h"
#include "distributed/lock_graph.h"
#include "distributed/metadata_cache.h"
#include "distributed/metadata_utility.h"
#include "distributed/remote_commands.h"
#include "distributed/time_constants.h"
#include "distributed/tuplestore.h"
#include "distributed/worker_manager.h"

#define EXCHANGE_NODE_VERSION_COMMAND \
		"SELECT citus_internal.exchange_node_version(%d, %d)"

/*
 * Whether a peer has citus_internal.exchange_node_version(). This needs a
 * query of its own: a query cannot call the function only if it exists, since
 * PostgreSQL looks up the functions of a query before it runs any part of it.
 */
#define EXCHANGE_FUNCTION_EXISTS_COMMAND \
		"SELECT (pg_catalog.to_regprocedure(" \
		"'citus_internal.exchange_node_version(integer,integer)') IS NOT NULL)::int"

/*
 * A peer whose exchange failed is retried EXCHANGE_RETRY_MIN_DELAY_MS after the
 * failure, and the delay doubles with each further failure up to
 * EXCHANGE_RETRY_MAX_DELAY_MS.
 */
#define EXCHANGE_RETRY_MIN_DELAY_MS (5 * 1000)
#define EXCHANGE_RETRY_MAX_DELAY_MS (60 * 1000)

/*
 * A known peer is rechecked after citus.cluster_version_recheck_interval plus
 * a random delay of up to this share of it, so that the rechecks of peers that
 * were learned together are spread out, and the two nodes of a pair rarely
 * recheck each other at the same time.
 */
#define RECHECK_MAX_JITTER_PERMILLE 250

/* bounds the time a daemon iteration spends on rechecking known peers */
#define MAX_RECHECKS_PER_ITERATION 16

/* number of columns StoreNodeCitusVersions() returns */
#define NODE_CITUS_VERSION_COLUMNS 5

/* number of columns citus_node_versions() returns */
#define CITUS_NODE_VERSIONS_COLUMNS 5


/*
 * Hash key: a node's endpoint as listed in pg_dist_node of a database. Each
 * database has its own pg_dist_node, so the maintenance daemon of a database
 * only adds, and prunes inactive endpoints from, the entries of that database.
 * Entries of databases that were dropped are pruned by any daemon.
 */
typedef struct NodeCitusVersionHashKey
{
	char hostname[WORKER_LENGTH];
	int32 port;
	Oid databaseOid;
} NodeCitusVersionHashKey;

/* hash entry: (hostname, port, database) -> loaded Citus version */
typedef struct NodeCitusVersionEntry
{
	/* hash key, must be the first field */
	NodeCitusVersionHashKey key;
	int32 citusVersion;

	/* when the version was recorded, and the jitter added to its next recheck */
	TimestampTz recordedAt;
	int recheckJitterPermille;

	/*
	 * Whether this node was in recovery when it looked the version up, and thus
	 * announced node ID 0, so that it forgets the version once it is promoted,
	 * see ForgetNodeVersionsLearnedInRecovery().
	 */
	bool learnedInRecovery;
} NodeCitusVersionEntry;

/*
 * The loaded Citus version that this node knows for a node that the queries of
 * the connection read from, see GetKnownNodeCitusVersions().
 */
typedef struct KnownNodeCitusVersion
{
	WorkerNode *node;

	/* the local node reports its own version, which needs no confirmation */
	bool isLocalNode;

	/* the version, or 0 while it is not known */
	int32 citusVersion;

	/* when a version of another node was last confirmed */
	TimestampTz lastConfirmed;
} KnownNodeCitusVersion;

/* what the map knows about the version of a peer */
typedef enum PeerVersionState
{
	PEER_VERSION_UNKNOWN,
	PEER_VERSION_RECHECK_DUE,
	PEER_VERSION_CURRENT
} PeerVersionState;

/* how an exchange of versions with a peer went */
typedef enum ExchangeResult
{
	EXCHANGE_SUCCEEDED,

	/* the peer could not be reached, e.g. because it is restarting */
	EXCHANGE_PEER_UNREACHABLE,

	/*
	 * The peer answered, but did not report its version, e.g. because it runs
	 * a Citus version without citus_internal.exchange_node_version().
	 */
	EXCHANGE_VERSION_NOT_REPORTED
} ExchangeResult;

/* a peer that the maintenance daemon exchanges versions with in an iteration */
typedef struct PeerExchange
{
	WorkerNode *peer;
	MultiConnection *connection;

	/* whether the connection is an idle one of the daemon, rather than our own */
	bool borrowedConnection;
} PeerExchange;

/* a peer whose version is due for a recheck */
typedef struct RecheckCandidate
{
	WorkerNode *peer;

	/* when the version of the peer was last confirmed */
	TimestampTz lastConfirmed;
} RecheckCandidate;

/* control struct guarding the shared-memory map */
typedef struct ClusterVersionControlData
{
	int trancheId;
	char *trancheName;
	LWLock lock;
} ClusterVersionControlData;

/*
 * Retry state of a peer whose exchange failed. It is local to the maintenance
 * daemon of a database, so that peers that cannot be reached (or that run a
 * Citus version without the exchange function) are not contacted, and logged
 * about, on every iteration.
 */
typedef struct PeerExchangeRetryEntry
{
	/* hash key, must be the first field */
	NodeCitusVersionHashKey key;
	int retryDelayMs;
	TimestampTz nextAttemptTime;
} PeerExchangeRetryEntry;


/* GUC: ms between rechecks of the version of a known peer, 0 or -1 disables */
int ClusterVersionRecheckInterval = 10 * MS_PER_MINUTE;

/* GUC: whether the maintenance daemon tracks the Citus versions of other nodes */
bool EnableClusterVersionTracking = true;

static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static ClusterVersionControlData *ClusterVersionControl = NULL;
static HTAB *NodeCitusVersionHash = NULL;

/* process-local, only used by the maintenance daemon */
static HTAB *PeerExchangeRetryHash = NULL;

/* process-local: whether this process logged that the map is full */
static bool ReportedFullNodeVersionMap = false;


PG_FUNCTION_INFO_V1(citus_version_num);
PG_FUNCTION_INFO_V1(citus_minimum_cluster_version);
PG_FUNCTION_INFO_V1(citus_minimum_cluster_version_num);
PG_FUNCTION_INFO_V1(citus_node_versions);
PG_FUNCTION_INFO_V1(citus_internal_exchange_node_version);

static text * CitusVersionNumToText(int32 versionNum);
static List * GetKnownNodeCitusVersions(void);
static int32 GetLocalPrimaryNodeId(void);
static void InitNodeCitusVersionHashKey(NodeCitusVersionHashKey *key,
										const char *nodeName, int32 nodePort);
static NodeCitusVersionEntry * FindNodeCitusVersionEntry(const char *nodeName,
														 int32 nodePort);
static void CheckAnnouncedNodeCitusVersion(const char *nodeName, int32 nodePort,
										   int32 announcedVersion);
static PeerVersionState GetPeerVersionState(const char *nodeName, int32 nodePort,
											TimestampTz now,
											TimestampTz *lastConfirmed);
static bool RechecksEnabled(void);
static bool RecheckIsDue(NodeCitusVersionEntry *entry, TimestampTz now);
static void ForgetNodeVersionsLearnedInRecovery(void);
static void ForgetNodeCitusVersion(const char *nodeName, int32 nodePort);
static void PruneStaleNodeVersions(List *activeNodeList);
static bool NodeEndpointInList(List *nodeList, const char *nodeName, int32 nodePort);
static ExchangeResult ExchangeCitusVersionWithPeer(MultiConnection *connection,
												   int32 announcedNodeId,
												   int32 *peerVersion);
static ExchangeResult FailedExchangeResult(MultiConnection *connection);
static bool RunSingleIntCommand(MultiConnection *connection, const char *command,
								int64 *value);
static void StartPeerExchange(WorkerNode *peer, List **exchangeList,
							  List **newConnectionList);
static int CompareRecheckCandidates(const ListCell *leftCell,
									const ListCell *rightCell);
static MultiConnection * BorrowIdleConnection(WorkerNode *peer);
static bool ExchangeIsBackingOff(WorkerNode *peer, TimestampTz now);
static void RecordFailedExchange(WorkerNode *peer, TimestampTz failureTime);
static void PruneExchangeRetryState(List *activeNodeList, TimestampTz now);
static uint32 NodeCitusVersionHashHash(const void *key, Size keysize);
static int NodeCitusVersionHashCompare(const void *a, const void *b, Size keysize);


/*
 * citus_version_num returns the Citus version of the loaded library as a single
 * integer, encoded as major * 10000 + minor * 100 + patch (e.g. 12.1.5 -> 120105).
 */
Datum
citus_version_num(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(CITUS_VERSION_NUM);
}


/*
 * citus_minimum_cluster_version returns the oldest (smallest) loaded Citus
 * version among the nodes that the queries of the connection read from (see
 * CitusMinimumClusterVersionNum()), formatted as "major.minor.patch". It is
 * served from the node-local shared-memory map, so there is no fan-out. It
 * returns NULL when the version of any of these nodes is not known, e.g. while
 * a peer is unreachable or runs a Citus version that cannot report its version
 * through citus_internal.exchange_node_version(), on hot standbys while
 * rechecks are disabled, and while citus.enable_cluster_version_tracking is
 * off. To compare versions, use citus_minimum_cluster_version_num(): as text,
 * 15.10.0 sorts before 15.9.0.
 */
Datum
citus_minimum_cluster_version(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	bool allKnown = false;
	int32 minimumVersion = CitusMinimumClusterVersionNum(&allKnown);
	if (!allKnown)
	{
		PG_RETURN_NULL();
	}

	PG_RETURN_TEXT_P(CitusVersionNumToText(minimumVersion));
}


/*
 * citus_minimum_cluster_version_num returns the same version as
 * citus_minimum_cluster_version(), encoded like citus_version_num(), so that
 * it compares correctly. It returns NULL in the same cases.
 */
Datum
citus_minimum_cluster_version_num(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	bool allKnown = false;
	int32 minimumVersion = CitusMinimumClusterVersionNum(&allKnown);
	if (!allKnown)
	{
		PG_RETURN_NULL();
	}

	PG_RETURN_INT32(minimumVersion);
}


/*
 * citus_node_versions lists the active nodes that the queries of the
 * connection read from, which citus_minimum_cluster_version() covers, with the
 * loaded Citus version that this node knows for each and when it was last
 * confirmed, so that operators can see which node makes the minimum NULL: its
 * version is NULL. The local node reports its own version, which needs no
 * confirmation.
 */
Datum
citus_node_versions(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	TupleDesc tupleDescriptor = NULL;
	Tuplestorestate *tupleStore = SetupTuplestore(fcinfo, &tupleDescriptor);

	List *knownVersionList = GetKnownNodeCitusVersions();

	KnownNodeCitusVersion *knownVersion = NULL;
	foreach_declared_ptr(knownVersion, knownVersionList)
	{
		Datum values[CITUS_NODE_VERSIONS_COLUMNS];
		bool isNulls[CITUS_NODE_VERSIONS_COLUMNS];

		memset(values, 0, sizeof(values));
		memset(isNulls, false, sizeof(isNulls));

		values[0] = PointerGetDatum(cstring_to_text(knownVersion->node->workerName));
		values[1] = Int32GetDatum(knownVersion->node->workerPort);

		int32 citusVersion = knownVersion->citusVersion;
		if (citusVersion > 0)
		{
			values[2] = PointerGetDatum(CitusVersionNumToText(citusVersion));
			values[3] = Int32GetDatum(citusVersion);
		}
		else
		{
			isNulls[2] = true;
			isNulls[3] = true;
		}

		if (citusVersion > 0 && !knownVersion->isLocalNode)
		{
			values[4] = TimestampTzGetDatum(knownVersion->lastConfirmed);
		}
		else
		{
			isNulls[4] = true;
		}

		tuplestore_putvalues(tupleStore, tupleDescriptor, values, isNulls);
	}

	PG_RETURN_VOID();
}


/*
 * citus_internal_exchange_node_version is the internal UDF a node's maintenance
 * daemon calls on each peer to announce its own loaded version. It returns the
 * loaded version of the receiver, which the sender records, since it looked it
 * up at the receiver's endpoint itself.
 *
 * The receiver does not record the announced version, though, but only checks
 * it against the version it has for the endpoint that its pg_dist_node lists
 * for the sender's node ID, see CheckAnnouncedNodeCitusVersion(). A sender the
 * receiver cannot find there (node ID 0, or metadata not synced yet) is
 * ignored; the receiver's own daemon contacts it once it appears in the
 * metadata.
 *
 * Finding the sender's endpoint needs a lock on pg_dist_node, for which the
 * receiver does not wait. The sender's daemon waits for the answer without a
 * time limit, so while an ACCESS EXCLUSIVE lock on pg_dist_node is held or
 * waited for, e.g. by a VACUUM FULL that waits for a long transaction, waiting
 * for it would hold up the daemon of the sender, and soon those of all other
 * nodes, until the lock is released. The receiver skips the check instead; a
 * changed version that it misses this way is noticed at its next recheck of
 * the sender.
 *
 * While the loaded Citus version of the receiver does not match the version of
 * its extension, e.g. in the middle of an upgrade to a new major version, it
 * returns NULL rather than raise an error like other Citus functions do: the
 * daemons of the other nodes call it on their own, and retry it until it
 * reports a version, so an error would be logged here on every attempt until
 * the upgrade is finished. They treat NULL like an error, as a version that was
 * not reported.
 */
Datum
citus_internal_exchange_node_version(PG_FUNCTION_ARGS)
{
	/* only called by superuser over an internal connection */
	EnsureSuperUser();

	if (!CheckCitusVersion(DEBUG1))
	{
		PG_RETURN_NULL();
	}

	int32 senderNodeId = PG_GETARG_INT32(0);
	int32 senderVersion = PG_GETARG_INT32(1);

	if (senderNodeId > 0)
	{
		/* do not wait for a lock on pg_dist_node, see above */
		if (ConditionalLockRelationOid(DistNodeRelationId(), AccessShareLock))
		{
			WorkerNode *senderNode = LookupNodeByNodeId(senderNodeId);
			if (senderNode != NULL)
			{
				CheckAnnouncedNodeCitusVersion(senderNode->workerName,
											   senderNode->workerPort, senderVersion);
			}
		}
		else
		{
			ereport(DEBUG1, (errmsg("skipping the check of the Citus version that "
									"node %d announced, since pg_dist_node is "
									"locked", senderNodeId)));
		}
	}

	PG_RETURN_INT32(CITUS_VERSION_NUM);
}


/*
 * CheckAnnouncedNodeCitusVersion handles a version that a sender announced for
 * the node at nodeName:nodePort, without recording it.
 *
 * The sender cannot prove that it is the server at that endpoint: it only
 * announces the node ID that its own metadata gives it. A clone that
 * citus_promote_clone_and_rebalance() promotes, for example, still has the
 * group ID, and thus the node ID, of its primary until the promotion assigns
 * it its own, so in the meantime it announces the primary's node ID with its
 * own version, which can differ. Recording that would make this node report
 * the clone's version for the primary, which could even be higher than the
 * primary's.
 *
 * Instead, the announcement only tells whether the version this node has for
 * the endpoint is still current:
 * - If it equals the announced version, the entry is refreshed, so that this
 *   node does not recheck a peer that just checked it.
 * - If it differs, the entry is removed. The version is then unknown, so the
 *   maintenance daemon looks it up at the endpoint itself in its next
 *   iteration, which costs one more round-trip, and gets the version of
 *   whichever server answers there. This is how peers learn the new version
 *   of a node that restarted with another version, or of a standby that took
 *   over the endpoint of its primary.
 * - If there is no entry, nothing changes, since the daemon looks the version
 *   up anyway. If earlier exchanges with the endpoint failed, e.g. while the
 *   peer did not have citus_internal.exchange_node_version() yet, it only
 *   does so after their retry delay of up to a minute.
 *
 * Refreshing an entry on an equal version cannot make it wrong even if the
 * sender is not the server at the endpoint: the entry already has that version.
 */
static void
CheckAnnouncedNodeCitusVersion(const char *nodeName, int32 nodePort,
							   int32 announcedVersion)
{
	if (NodeCitusVersionHash == NULL)
	{
		return;
	}

	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, nodeName, nodePort);

	TimestampTz now = GetCurrentTimestamp();

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	bool found = false;
	NodeCitusVersionEntry *entry =
		hash_search(NodeCitusVersionHash, &key, HASH_FIND, &found);
	if (found)
	{
		if (entry->citusVersion == announcedVersion)
		{
			entry->recordedAt = now;
		}
		else
		{
			hash_search(NodeCitusVersionHash, &key, HASH_REMOVE, NULL);
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);
}


/*
 * GetLocalPrimaryNodeId returns the node ID of this node, which is the primary
 * of its group while it is not in recovery. GetLocalNodeId() is not used for
 * that: it returns the first active node of the local group in the order of
 * pg_dist_node, which can be a secondary in the same group and cluster, added
 * with citus_add_secondary_node(), once an update moved the row of the primary
 * behind its row. This node would then announce the node ID of the secondary,
 * which the other nodes ignore, and call itself as if it were another node.
 * Only if the group has no primary in the cluster of this node, e.g. on a
 * promoted read replica whose metadata still lists it as a secondary, does it
 * fall back to GetLocalNodeId().
 */
static int32
GetLocalPrimaryNodeId(void)
{
	WorkerNode *primaryNode = PrimaryNodeForGroup(GetLocalGroupId(), NULL);
	if (primaryNode != NULL)
	{
		return primaryNode->nodeId;
	}

	return GetLocalNodeId();
}


/*
 * GetKnownNodeCitusVersions returns, for each active node that the queries of
 * the current connection read from (see ActiveReadableNodeList()), the loaded
 * Citus version that this node knows for it, as a list of
 * KnownNodeCitusVersion. These are the primaries, or with
 * citus.use_secondary_nodes set to 'always' the secondaries of
 * citus.cluster_name, e.g. on the nodes of a follower cluster that serves as a
 * read replica. The local node reports CITUS_VERSION_NUM, and the others the
 * version that the shared-memory map has for their current endpoint, if any.
 *
 * The maintenance daemon only tracks the nodes that its server reads from,
 * which depend on the settings in the configuration of the server, so the
 * versions of the nodes that a connection reads from with other settings are
 * not known.
 *
 * It only reads metadata and shared memory, so it also works in recovery,
 * where writes are not allowed. A hot standby shares the group, and thus the
 * node ID, of its primary, but is a different server. Therefore, in recovery
 * no node is treated as the local node; their versions are known only if the
 * standby learned them, which it does while rechecks are enabled. While
 * citus.enable_cluster_version_tracking is off, the learned versions are not
 * used either, since nothing keeps them current.
 */
static List *
GetKnownNodeCitusVersions(void)
{
	bool inRecovery = RecoveryInProgress();
	int32 localNodeId = inRecovery ? 0 : GetLocalPrimaryNodeId();
	List *nodeList = ActiveReadableNodeList();

	/*
	 * Nothing keeps the learned versions current while tracking is disabled,
	 * and a standby cannot refresh what it learned without rechecks.
	 */
	bool ignoreLearnedVersions = !EnableClusterVersionTracking ||
								 (inRecovery && !RechecksEnabled());

	List *knownVersionList = NIL;

	WorkerNode *workerNode = NULL;
	foreach_declared_ptr(workerNode, nodeList)
	{
		KnownNodeCitusVersion *knownVersion = palloc0(sizeof(KnownNodeCitusVersion));
		knownVersion->node = workerNode;
		knownVersion->isLocalNode = !inRecovery && workerNode->nodeId == localNodeId;
		if (knownVersion->isLocalNode)
		{
			knownVersion->citusVersion = CITUS_VERSION_NUM;
		}

		knownVersionList = lappend(knownVersionList, knownVersion);
	}

	if (ignoreLearnedVersions)
	{
		return knownVersionList;
	}

	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	KnownNodeCitusVersion *learnedVersion = NULL;
	foreach_declared_ptr(learnedVersion, knownVersionList)
	{
		if (learnedVersion->isLocalNode)
		{
			continue;
		}

		NodeCitusVersionEntry *entry =
			FindNodeCitusVersionEntry(learnedVersion->node->workerName,
									  learnedVersion->node->workerPort);
		if (entry != NULL && entry->citusVersion > 0)
		{
			learnedVersion->citusVersion = entry->citusVersion;
			learnedVersion->lastConfirmed = entry->recordedAt;
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	return knownVersionList;
}


/*
 * CitusMinimumClusterVersionNum returns the smallest loaded Citus version among
 * the active nodes that the queries of the current connection read from, as
 * GetKnownNodeCitusVersions() returns them, and CITUS_VERSION_NUM. If allKnown
 * is not NULL, it is set to false when the version of any of these nodes is
 * not known for its current endpoint; the returned value then only covers the
 * known nodes, and can be higher than the version of a node that is not known,
 * so feature checks should use CitusClusterVersionAtLeast(), which returns
 * false then.
 */
int32
CitusMinimumClusterVersionNum(bool *allKnown)
{
	List *knownVersionList = GetKnownNodeCitusVersions();
	int32 minimumVersion = CITUS_VERSION_NUM;
	bool everythingKnown = true;

	KnownNodeCitusVersion *knownVersion = NULL;
	foreach_declared_ptr(knownVersion, knownVersionList)
	{
		if (knownVersion->citusVersion <= 0)
		{
			everythingKnown = false;
		}
		else if (knownVersion->citusVersion < minimumVersion)
		{
			minimumVersion = knownVersion->citusVersion;
		}
	}

	if (allKnown != NULL)
	{
		*allKnown = everythingKnown;
	}

	return minimumVersion;
}


/*
 * CitusClusterVersionAtLeast returns whether every active node that the queries
 * of the current connection read from is known to have loaded at least the
 * Citus version versionNum, encoded like CITUS_VERSION_NUM, and false while the
 * version of any of them is not known. Feature checks should use it rather than
 * CitusMinimumClusterVersionNum(), whose result only covers the nodes whose
 * versions are known, so that they cannot forget to check that.
 */
bool
CitusClusterVersionAtLeast(int32 versionNum)
{
	bool allKnown = false;
	int32 minimumVersion = CitusMinimumClusterVersionNum(&allKnown);

	return allKnown && minimumVersion >= versionNum;
}


/*
 * SetNodeCitusVersion records citusVersion as the loaded Citus version of the
 * node at nodeName:nodePort in the current database's part of the map, and
 * returns whether it did. The map has room for citus.max_worker_nodes_tracked
 * entries for all databases together. If it is full, a new endpoint is not
 * recorded and stays "unknown", which is the safe answer for feature gating;
 * this is logged once per process. learnedInRecovery tells whether this node
 * was in recovery when it looked the version up.
 */
bool
SetNodeCitusVersion(const char *nodeName, int32 nodePort, int32 citusVersion,
					bool learnedInRecovery)
{
	if (NodeCitusVersionHash == NULL)
	{
		return false;
	}

	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, nodeName, nodePort);

	TimestampTz now = GetCurrentTimestamp();
	int recheckJitterPermille =
		(int) pg_prng_uint64_range(&pg_global_prng_state, 0,
								   RECHECK_MAX_JITTER_PERMILLE);

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	bool found = false;
	NodeCitusVersionEntry *entry =
		hash_search(NodeCitusVersionHash, &key, HASH_ENTER_NULL, &found);
	if (entry != NULL)
	{
		entry->citusVersion = citusVersion;
		entry->recordedAt = now;
		entry->recheckJitterPermille = recheckJitterPermille;
		entry->learnedInRecovery = learnedInRecovery;
	}

	LWLockRelease(&ClusterVersionControl->lock);

	if (entry == NULL && !ReportedFullNodeVersionMap)
	{
		ReportedFullNodeVersionMap = true;
		ereport(WARNING, (errmsg("could not record the Citus version of node %s:%d",
								 nodeName, nodePort),
						  errdetail("The map of the Citus versions of other nodes is "
									"full, so citus_minimum_cluster_version() "
									"returns NULL until it has room."),
						  errhint("Increase citus.max_worker_nodes_tracked, which "
								  "sets the size of the map for all databases "
								  "together, and restart the server.")));
	}

	return entry != NULL;
}


/*
 * AnnounceLocalCitusVersion makes sure this database's part of the map has a
 * current entry for the endpoint of every active peer that this node reads from
 * (see CitusMinimumClusterVersionNum()). The maintenance daemon calls it on
 * every iteration, so it is cheap when nothing changed: peers whose entry is
 * current are skipped without a round-trip. Every other peer, i.e. one without
 * an entry or one that is due for a recheck, is sent this node's version and
 * its reply is recorded, except that at most MAX_RECHECKS_PER_ITERATION peers
 * are rechecked per iteration, those whose versions were confirmed longest
 * ago. A failed exchange is retried after a delay that starts when it failed
 * and doubles with each failure, up to a minute; whether the version known
 * before is kept depends on how it failed, see below. The connections to all
 * these peers are established at the same time, so peers whose connection
 * attempts hang hold up the daemon for up to citus.node_connection_timeout per
 * iteration in total, rather than per peer. Peers that fail together are
 * retried together, so for peers that stop responding at the same time, this
 * happens about once a minute. The exchanges then run one at a time, which is
 * quick for peers that answer. Must run inside a transaction.
 */
void
AnnounceLocalCitusVersion(void)
{
	bool inRecovery = RecoveryInProgress();

	/*
	 * What a standby learned is current, but the peers still have the version
	 * of the old primary at its address: once promoted, forget it, so that the
	 * node announces itself to every peer. The entries remember that they were
	 * learned in recovery, rather than this process remembering that it ran in
	 * recovery, so that this also happens if the maintenance daemon restarts
	 * right after the promotion.
	 */
	if (!inRecovery)
	{
		ForgetNodeVersionsLearnedInRecovery();
	}

	/*
	 * Nobody announces to a standby, so it could never refresh what it learned
	 * without rechecks.
	 */
	if (inRecovery && !RechecksEnabled())
	{
		return;
	}

	/*
	 * Track the nodes that this node reads from: the primaries, or on a read
	 * replica, whose configuration sets citus.use_secondary_nodes to 'always'
	 * and citus.cluster_name, the secondaries of its cluster. Primaries thus
	 * never call the nodes of a read replica.
	 */
	List *nodeList = ActiveReadableNodeList();

	/* drop entries for endpoints that this node no longer reads from */
	PruneStaleNodeVersions(nodeList);

	/*
	 * Peers check our announcement against the version they have for our
	 * pg_dist_node endpoint, that of the primary of our group (see
	 * GetLocalPrimaryNodeId()). If we are not in the metadata (e.g. a
	 * coordinator that was never added to it), announce node ID 0: peers then
	 * ignore it, but we still learn their versions. A standby announces node ID
	 * 0 as well, since its pg_dist_node entry is its primary's, and no primary
	 * is the local node.
	 */
	int32 localNodeId = inRecovery ? 0 : GetLocalPrimaryNodeId();
	int32 announcedNodeId = localNodeId;
	if (localNodeId <= 0 ||
		localNodeId == GLOBAL_PID_NODE_ID_FOR_NODES_NOT_IN_METADATA)
	{
		announcedNodeId = 0;
	}

	TimestampTz now = GetCurrentTimestamp();
	List *exchangeList = NIL;
	List *newConnectionList = NIL;
	List *recheckCandidateList = NIL;

	WorkerNode *peer = NULL;
	foreach_declared_ptr(peer, nodeList)
	{
		if (peer->nodeId == localNodeId)
		{
			continue;
		}

		TimestampTz lastConfirmed = 0;
		PeerVersionState versionState =
			GetPeerVersionState(peer->workerName, peer->workerPort, now,
								&lastConfirmed);
		if (versionState == PEER_VERSION_CURRENT || ExchangeIsBackingOff(peer, now))
		{
			continue;
		}

		/*
		 * Collect the peers that are due for a recheck, to pick the ones to
		 * recheck below. Only rechecks count against
		 * MAX_RECHECKS_PER_ITERATION: peers whose version is not known yet are
		 * all called in this iteration, since the functions return NULL until
		 * their versions are known.
		 */
		if (versionState == PEER_VERSION_RECHECK_DUE)
		{
			RecheckCandidate *candidate = palloc0(sizeof(RecheckCandidate));
			candidate->peer = peer;
			candidate->lastConfirmed = lastConfirmed;
			recheckCandidateList = lappend(recheckCandidateList, candidate);
			continue;
		}

		StartPeerExchange(peer, &exchangeList, &newConnectionList);
	}

	/*
	 * Recheck the peers whose versions were confirmed longest ago. The node
	 * list comes in the same order on every iteration, so taking the first
	 * peers that are due would let the ones at its front take every recheck
	 * once they are due again by the next iteration, e.g. with an interval
	 * shorter than an iteration, and the others would never be rechecked. A
	 * recheck makes a peer the one confirmed most recently, so every peer that
	 * is due gets its turn.
	 */
	if (list_length(recheckCandidateList) > MAX_RECHECKS_PER_ITERATION)
	{
		list_sort(recheckCandidateList, CompareRecheckCandidates);
		recheckCandidateList = list_truncate(recheckCandidateList,
											 MAX_RECHECKS_PER_ITERATION);
	}

	RecheckCandidate *recheck = NULL;
	foreach_declared_ptr(recheck, recheckCandidateList)
	{
		StartPeerExchange(recheck->peer, &exchangeList, &newConnectionList);
	}

	/*
	 * Establish our own connections at the same time, like deadlock detection,
	 * so that peers whose connection attempts hang, e.g. because their machine
	 * is off, hold up the daemon for at most citus.node_connection_timeout in
	 * total, rather than for that long each.
	 */
	if (newConnectionList != NIL)
	{
		FinishConnectionListEstablishment(newConnectionList);
	}

	/*
	 * The retry delays of failed exchanges count from here, after the connection
	 * attempts, rather than from the start of the iteration, so that they still
	 * separate the attempts when the connection attempts took up to
	 * citus.node_connection_timeout. Counting from the same moment also keeps
	 * peers that fail together on the same schedule, so that their retries keep
	 * sharing one timeout.
	 */
	TimestampTz attemptEndTime = GetCurrentTimestamp();

	PeerExchange *exchange = NULL;
	foreach_declared_ptr(exchange, exchangeList)
	{
		peer = exchange->peer;

		int32 peerVersion = 0;
		ExchangeResult exchangeResult =
			ExchangeCitusVersionWithPeer(exchange->connection, announcedNodeId,
										 &peerVersion);

		/*
		 * A borrowed connection stays cached for its owner; if it broke, it is
		 * closed at the end of the transaction anyway.
		 */
		if (!exchange->borrowedConnection)
		{
			CloseConnection(exchange->connection);
		}

		/*
		 * A peer that answers without reporting its version might run a Citus
		 * version without the exchange function, e.g. after a rollback, so the
		 * version known before might be higher than the one it runs: forget it,
		 * so that the functions return NULL until the version can be looked up
		 * again. A peer that cannot be reached, e.g. while it restarts, keeps
		 * its version, since queries cannot reach it either, and a retry checks
		 * it once it is back. A version that does not fit into a full map is
		 * not recorded. In all these cases, the peer is retried after a delay.
		 */
		if (exchangeResult == EXCHANGE_VERSION_NOT_REPORTED)
		{
			ForgetNodeCitusVersion(peer->workerName, peer->workerPort);
		}

		if (exchangeResult != EXCHANGE_SUCCEEDED ||
			!SetNodeCitusVersion(peer->workerName, peer->workerPort, peerVersion,
								 inRecovery))
		{
			RecordFailedExchange(peer, attemptEndTime);
		}
	}

	/* forget the retry state of peers that are current now, or no longer active */
	PruneExchangeRetryState(nodeList, now);
}


/*
 * ExchangeCitusVersionWithPeer runs citus_internal.exchange_node_version() on the
 * peer at the other end of the connection, telling it our node ID and version
 * and receiving its version in *peerVersion, and returns how that went. It does
 * not raise: failures are expected while a peer restarts, while it runs a Citus
 * version without the exchange function, or in the middle of its upgrade, so
 * they are only logged at DEBUG1.
 *
 * It first checks that the peer has the function, since calling a function that
 * does not exist logs an error on the peer, which would happen on every
 * attempt. This also applies to rechecks of peers that had the function: a peer
 * that is rolled back to an older Citus version loses it.
 */
static ExchangeResult
ExchangeCitusVersionWithPeer(MultiConnection *connection, int32 announcedNodeId,
							 int32 *peerVersion)
{
	ExchangeResult result = EXCHANGE_PEER_UNREACHABLE;
	int64 functionExists = 0;
	int64 version = 0;

	if (connection->pgConn == NULL ||
		PQstatus(connection->pgConn) != CONNECTION_OK)
	{
		ReportConnectionError(connection, DEBUG1);
	}
	else if (!RunSingleIntCommand(connection, EXCHANGE_FUNCTION_EXISTS_COMMAND,
								  &functionExists))
	{
		result = FailedExchangeResult(connection);
	}
	else if (functionExists != 1)
	{
		ereport(DEBUG1, (errmsg("node %s:%d does not have "
								"citus_internal.exchange_node_version()",
								connection->hostname, connection->port)));
		result = EXCHANGE_VERSION_NOT_REPORTED;
	}
	else
	{
		char *command = psprintf(EXCHANGE_NODE_VERSION_COMMAND, announcedNodeId,
								 CITUS_VERSION_NUM);
		if (RunSingleIntCommand(connection, command, &version))
		{
			*peerVersion = (int32) version;
			result = EXCHANGE_SUCCEEDED;
		}
		else
		{
			result = FailedExchangeResult(connection);
		}
	}

	return result;
}


/*
 * FailedExchangeResult tells why a command of an exchange over the connection
 * failed: if the connection broke, the peer could not be reached, e.g. because
 * it is restarting. Otherwise, the peer answered without reporting its version:
 * with an error, e.g. because the exchange function was dropped, or with NULL,
 * because its loaded Citus version does not match the version of its
 * extension.
 */
static ExchangeResult
FailedExchangeResult(MultiConnection *connection)
{
	if (connection->pgConn == NULL ||
		PQstatus(connection->pgConn) != CONNECTION_OK)
	{
		return EXCHANGE_PEER_UNREACHABLE;
	}

	return EXCHANGE_VERSION_NOT_REPORTED;
}


/*
 * RunSingleIntCommand runs command over the connection and returns its single
 * integer result in *value. Best-effort: returns false (without raising) if the
 * command failed or did not return a single non-NULL value, and logs why at
 * DEBUG1.
 */
static bool
RunSingleIntCommand(MultiConnection *connection, const char *command, int64 *value)
{
	if (SendRemoteCommand(connection, command) == 0)
	{
		ReportConnectionError(connection, DEBUG1);
		return false;
	}

	bool raiseInterrupts = true;
	PGresult *result = GetRemoteCommandResult(connection, raiseInterrupts);
	bool succeeded = false;

	if (!IsResponseOK(result))
	{
		ReportResultError(connection, result, DEBUG1);
	}
	else if (PQntuples(result) == 1 && PQnfields(result) == 1 &&
			 !PQgetisnull(result, 0, 0))
	{
		*value = ParseIntField(result, 0, 0);
		succeeded = true;
	}
	else
	{
		ereport(DEBUG1, (errmsg("node %s:%d did not return a value for: %s",
								connection->hostname, connection->port, command)));
	}

	PQclear(result);
	ForgetResults(connection);

	return succeeded;
}


/*
 * StartPeerExchange adds an exchange of versions with the peer to exchangeList.
 * It borrows an idle connection that the daemon already holds to the peer,
 * which is usually the one of deadlock detection. Otherwise, it starts a
 * connection of its own and adds it to newConnectionList, so that the caller
 * establishes it together with the others, and closes it right after the
 * exchange, so that the daemon does not leave an idle connection behind on
 * every peer, which would show up in citus_stat_activity there.
 */
static void
StartPeerExchange(WorkerNode *peer, List **exchangeList, List **newConnectionList)
{
	PeerExchange *exchange = palloc0(sizeof(PeerExchange));
	exchange->peer = peer;
	exchange->connection = BorrowIdleConnection(peer);
	exchange->borrowedConnection = exchange->connection != NULL;
	if (!exchange->borrowedConnection)
	{
		exchange->connection = StartNodeConnection(FORCE_NEW_CONNECTION,
												   peer->workerName,
												   peer->workerPort);
		*newConnectionList = lappend(*newConnectionList, exchange->connection);
	}

	*exchangeList = lappend(*exchangeList, exchange);
}


/*
 * CompareRecheckCandidates is a list_sort() comparator that orders
 * RecheckCandidates by when the versions of their peers were last confirmed,
 * oldest first.
 */
static int
CompareRecheckCandidates(const ListCell *leftCell, const ListCell *rightCell)
{
	RecheckCandidate *left = (RecheckCandidate *) lfirst(leftCell);
	RecheckCandidate *right = (RecheckCandidate *) lfirst(rightCell);

	return timestamptz_cmp_internal(left->lastConfirmed, right->lastConfirmed);
}


/*
 * BorrowIdleConnection returns an idle, healthy connection to the peer that
 * this process already has open, or NULL if there is none.
 */
static MultiConnection *
BorrowIdleConnection(WorkerNode *peer)
{
	MultiConnection *connection = ConnectionAvailableToNode(peer->workerName,
															peer->workerPort,
															CurrentUserName(),
															CurrentDatabaseName());
	if (connection == NULL ||
		connection->pgConn == NULL ||
		PQstatus(connection->pgConn) != CONNECTION_OK ||
		PQtransactionStatus(connection->pgConn) != PQTRANS_IDLE)
	{
		return NULL;
	}

	return connection;
}


/*
 * ExchangeIsBackingOff returns whether an earlier exchange with the peer failed
 * and its retry delay has not passed yet.
 */
static bool
ExchangeIsBackingOff(WorkerNode *peer, TimestampTz now)
{
	if (PeerExchangeRetryHash == NULL)
	{
		return false;
	}

	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, peer->workerName, peer->workerPort);

	bool found = false;
	PeerExchangeRetryEntry *retryEntry =
		hash_search(PeerExchangeRetryHash, &key, HASH_FIND, &found);

	return found && now < retryEntry->nextAttemptTime;
}


/*
 * RecordFailedExchange schedules the next exchange attempt with the peer, a
 * retry delay after failureTime, doubling the retry delay of the previous
 * failure up to EXCHANGE_RETRY_MAX_DELAY_MS.
 */
static void
RecordFailedExchange(WorkerNode *peer, TimestampTz failureTime)
{
	if (PeerExchangeRetryHash == NULL)
	{
		HASHCTL info;
		memset(&info, 0, sizeof(info));
		info.keysize = sizeof(NodeCitusVersionHashKey);
		info.entrysize = sizeof(PeerExchangeRetryEntry);
		info.hash = NodeCitusVersionHashHash;
		info.match = NodeCitusVersionHashCompare;

		/* must outlive the transaction */
		info.hcxt = TopMemoryContext;

		PeerExchangeRetryHash = hash_create("Citus Cluster Version Retry Hash", 32,
											&info, HASH_ELEM | HASH_FUNCTION |
											HASH_COMPARE | HASH_CONTEXT);
	}

	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, peer->workerName, peer->workerPort);

	bool found = false;
	PeerExchangeRetryEntry *retryEntry =
		hash_search(PeerExchangeRetryHash, &key, HASH_ENTER, &found);

	retryEntry->retryDelayMs = found ?
							   Min(retryEntry->retryDelayMs * 2,
								   EXCHANGE_RETRY_MAX_DELAY_MS) :
							   EXCHANGE_RETRY_MIN_DELAY_MS;
	retryEntry->nextAttemptTime = TimestampTzPlusMilliseconds(failureTime,
															  retryEntry->retryDelayMs);
}


/*
 * PruneExchangeRetryState removes the retry state of peers whose version is
 * current now (e.g. because they announced themselves after a restart), or that
 * this node no longer reads from. A peer whose exchange failed is not current,
 * whether it kept its version or not, so it keeps backing off.
 */
static void
PruneExchangeRetryState(List *activeNodeList, TimestampTz now)
{
	if (PeerExchangeRetryHash == NULL)
	{
		return;
	}

	HASH_SEQ_STATUS status;
	hash_seq_init(&status, PeerExchangeRetryHash);

	PeerExchangeRetryEntry *retryEntry = NULL;
	while ((retryEntry = (PeerExchangeRetryEntry *) hash_seq_search(&status)) != NULL)
	{
		if (!NodeEndpointInList(activeNodeList, retryEntry->key.hostname,
								retryEntry->key.port) ||
			GetPeerVersionState(retryEntry->key.hostname, retryEntry->key.port,
								now, NULL) == PEER_VERSION_CURRENT)
		{
			/* removing the entry that the scan just returned is allowed */
			hash_search(PeerExchangeRetryHash, &retryEntry->key, HASH_REMOVE, NULL);
		}
	}
}


/*
 * ForgetNodeVersionsLearnedInRecovery removes the current database's entries
 * that were learned in recovery, i.e. while this node was a standby and
 * announced node ID 0, and if there were any, the retry state of this daemon,
 * so that a node that got promoted exchanges versions with every peer again.
 * Called on every iteration on primaries, so it first checks under a shared
 * lock whether there is anything to remove.
 */
static void
ForgetNodeVersionsLearnedInRecovery(void)
{
	bool hasEntriesLearnedInRecovery = false;

	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	HASH_SEQ_STATUS status;
	hash_seq_init(&status, NodeCitusVersionHash);

	NodeCitusVersionEntry *entry = NULL;
	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		if (entry->key.databaseOid == MyDatabaseId && entry->learnedInRecovery)
		{
			hasEntriesLearnedInRecovery = true;
			hash_seq_term(&status);
			break;
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	if (!hasEntriesLearnedInRecovery)
	{
		return;
	}

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	hash_seq_init(&status, NodeCitusVersionHash);

	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		if (entry->key.databaseOid == MyDatabaseId && entry->learnedInRecovery)
		{
			/* removing the entry that the scan just returned is allowed */
			hash_search(NodeCitusVersionHash, &entry->key, HASH_REMOVE, NULL);
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	if (PeerExchangeRetryHash != NULL)
	{
		hash_destroy(PeerExchangeRetryHash);
		PeerExchangeRetryHash = NULL;
	}
}


/*
 * ForgetNodeCitusVersion removes the version of the node at nodeName:nodePort
 * from the current database's part of the map, if it has one.
 */
static void
ForgetNodeCitusVersion(const char *nodeName, int32 nodePort)
{
	if (NodeCitusVersionHash == NULL)
	{
		return;
	}

	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, nodeName, nodePort);

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);
	hash_search(NodeCitusVersionHash, &key, HASH_REMOVE, NULL);
	LWLockRelease(&ClusterVersionControl->lock);
}


/*
 * PruneStaleNodeVersions removes this database's entries for endpoints that
 * this node no longer reads from, e.g. after citus_remove_node(),
 * citus_disable_node() or citus_update_node(), as well as the entries of
 * databases that no longer exist. Readers ignore such entries, but pruning them
 * means an endpoint that is added back later is exchanged with again (its server
 * may have changed version meanwhile), and keeps the fixed-size map from filling
 * up over many node add/remove cycles.
 */
static void
PruneStaleNodeVersions(List *activeNodeList)
{
	bool hasStaleEntries = false;
	List *otherDatabaseOidList = NIL;

	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	HASH_SEQ_STATUS status;
	hash_seq_init(&status, NodeCitusVersionHash);

	NodeCitusVersionEntry *entry = NULL;
	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		if (entry->key.databaseOid != MyDatabaseId)
		{
			otherDatabaseOidList = list_append_unique_oid(otherDatabaseOidList,
														  entry->key.databaseOid);
		}
		else if (!NodeEndpointInList(activeNodeList, entry->key.hostname,
									 entry->key.port))
		{
			hasStaleEntries = true;
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	/* look up the other databases without holding the lock */
	List *droppedDatabaseOidList = NIL;
	Oid databaseOid = InvalidOid;
	foreach_declared_oid(databaseOid, otherDatabaseOidList)
	{
		if (!SearchSysCacheExists1(DATABASEOID, ObjectIdGetDatum(databaseOid)))
		{
			droppedDatabaseOidList = lappend_oid(droppedDatabaseOidList, databaseOid);
		}
	}

	if (!hasStaleEntries && droppedDatabaseOidList == NIL)
	{
		return;
	}

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	hash_seq_init(&status, NodeCitusVersionHash);

	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		bool isStale = false;
		if (entry->key.databaseOid == MyDatabaseId)
		{
			isStale = !NodeEndpointInList(activeNodeList, entry->key.hostname,
										  entry->key.port);
		}
		else
		{
			isStale = list_member_oid(droppedDatabaseOidList, entry->key.databaseOid);
		}

		if (isStale)
		{
			/* removing the entry that the scan just returned is allowed */
			hash_search(NodeCitusVersionHash, &entry->key, HASH_REMOVE, NULL);
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);
}


/*
 * NodeEndpointInList returns whether a node with the given endpoint is present
 * in a list of WorkerNode.
 */
static bool
NodeEndpointInList(List *nodeList, const char *nodeName, int32 nodePort)
{
	WorkerNode *workerNode = NULL;
	foreach_declared_ptr(workerNode, nodeList)
	{
		if (workerNode->workerPort == nodePort &&
			strncmp(workerNode->workerName, nodeName, WORKER_LENGTH) == 0)
		{
			return true;
		}
	}

	return false;
}


/*
 * GetPeerVersionState returns whether the map has a version for the node at
 * nodeName:nodePort in the current database, and if so, whether it is due for
 * a recheck. If it has one and lastConfirmed is not NULL, it sets
 * lastConfirmed to when the version was last confirmed.
 */
static PeerVersionState
GetPeerVersionState(const char *nodeName, int32 nodePort, TimestampTz now,
					TimestampTz *lastConfirmed)
{
	PeerVersionState versionState = PEER_VERSION_UNKNOWN;

	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	NodeCitusVersionEntry *entry = FindNodeCitusVersionEntry(nodeName, nodePort);
	if (entry != NULL && entry->citusVersion > 0)
	{
		versionState = RecheckIsDue(entry, now) ? PEER_VERSION_RECHECK_DUE :
					   PEER_VERSION_CURRENT;

		if (lastConfirmed != NULL)
		{
			*lastConfirmed = entry->recordedAt;
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	return versionState;
}


/*
 * RechecksEnabled returns whether the daemon rechecks the versions of known
 * peers. Like the other intervals of the maintenance daemon, a
 * citus.cluster_version_recheck_interval of 0 disables them as -1 does, rather
 * than rechecking on every iteration.
 */
static bool
RechecksEnabled(void)
{
	return ClusterVersionRecheckInterval > 0;
}


/*
 * RecheckIsDue returns whether the version in the entry was recorded longer
 * than citus.cluster_version_recheck_interval, plus the entry's jitter, ago.
 */
static bool
RecheckIsDue(NodeCitusVersionEntry *entry, TimestampTz now)
{
	if (!RechecksEnabled())
	{
		return false;
	}

	int64 recheckDelayMs = (int64) ClusterVersionRecheckInterval *
						   (1000 + entry->recheckJitterPermille) / 1000;

	return now >= TimestampTzPlusMilliseconds(entry->recordedAt, recheckDelayMs);
}


/*
 * FindNodeCitusVersionEntry returns the map entry for the node at
 * nodeName:nodePort in the current database, or NULL if there is none. The
 * caller must hold the map's lock.
 */
static NodeCitusVersionEntry *
FindNodeCitusVersionEntry(const char *nodeName, int32 nodePort)
{
	NodeCitusVersionHashKey key;
	InitNodeCitusVersionHashKey(&key, nodeName, nodePort);

	bool found = false;
	NodeCitusVersionEntry *entry =
		hash_search(NodeCitusVersionHash, &key, HASH_FIND, &found);

	return found ? entry : NULL;
}


/*
 * InitNodeCitusVersionHashKey fills key for the node at nodeName:nodePort in
 * the current database.
 */
static void
InitNodeCitusVersionHashKey(NodeCitusVersionHashKey *key, const char *nodeName,
							int32 nodePort)
{
	memset(key, 0, sizeof(NodeCitusVersionHashKey));
	strlcpy(key->hostname, nodeName, WORKER_LENGTH);
	key->port = nodePort;
	key->databaseOid = MyDatabaseId;
}


/*
 * NodeCitusVersionHashHash is the hash function of the version map, hashing the
 * hostname string rather than the whole fixed-size buffer.
 */
static uint32
NodeCitusVersionHashHash(const void *key, Size keysize)
{
	const NodeCitusVersionHashKey *hashKey = (const NodeCitusVersionHashKey *) key;

	uint32 hash = string_hash(hashKey->hostname, WORKER_LENGTH);
	hash = hash_combine(hash, hash_uint32(hashKey->port));
	hash = hash_combine(hash, hash_uint32(hashKey->databaseOid));

	return hash;
}


/*
 * NodeCitusVersionHashCompare is the match function of the version map; it
 * returns 0 when both keys refer to the same endpoint in the same database.
 */
static int
NodeCitusVersionHashCompare(const void *a, const void *b, Size keysize)
{
	const NodeCitusVersionHashKey *keyA = (const NodeCitusVersionHashKey *) a;
	const NodeCitusVersionHashKey *keyB = (const NodeCitusVersionHashKey *) b;

	if (keyA->port != keyB->port ||
		keyA->databaseOid != keyB->databaseOid ||
		strncmp(keyA->hostname, keyB->hostname, WORKER_LENGTH) != 0)
	{
		return 1;
	}

	return 0;
}


/*
 * StoreNodeCitusVersions adds a row for every entry of the map, of every
 * database, to tupleStore: the OID of the database whose pg_dist_node lists
 * the endpoint, the endpoint, its version and when the version was recorded.
 */
void
StoreNodeCitusVersions(Tuplestorestate *tupleStore, TupleDesc tupleDescriptor)
{
	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	HASH_SEQ_STATUS status;
	hash_seq_init(&status, NodeCitusVersionHash);

	NodeCitusVersionEntry *entry = NULL;
	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		Datum values[NODE_CITUS_VERSION_COLUMNS];
		bool isNulls[NODE_CITUS_VERSION_COLUMNS];

		memset(isNulls, false, sizeof(isNulls));

		values[0] = ObjectIdGetDatum(entry->key.databaseOid);
		values[1] = PointerGetDatum(cstring_to_text(entry->key.hostname));
		values[2] = Int32GetDatum(entry->key.port);
		values[3] = Int32GetDatum(entry->citusVersion);
		values[4] = TimestampTzGetDatum(entry->recordedAt);

		tuplestore_putvalues(tupleStore, tupleDescriptor, values, isNulls);
	}

	LWLockRelease(&ClusterVersionControl->lock);
}


/*
 * CitusVersionNumToText decodes a citus_version_num() style integer
 * (major * 10000 + minor * 100 + patch) into a "major.minor.patch" string.
 */
static text *
CitusVersionNumToText(int32 versionNum)
{
	int32 major = versionNum / 10000;
	int32 minor = (versionNum / 100) % 100;
	int32 patch = versionNum % 100;

	return cstring_to_text(psprintf("%d.%d.%d", major, minor, patch));
}


/*
 * ClusterVersionShmemSize returns the amount of shared memory needed for the
 * per-node Citus version map.
 */
size_t
ClusterVersionShmemSize(void)
{
	Size size = 0;

	size = add_size(size, sizeof(ClusterVersionControlData));
	size = add_size(size, hash_estimate_size(MaxWorkerNodesTracked,
											 sizeof(NodeCitusVersionEntry)));

	return size;
}


/*
 * InitializeClusterVersionShmem chains the shared memory startup hook used to
 * allocate the version map. Called from _PG_init.
 */
void
InitializeClusterVersionShmem(void)
{
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = ClusterVersionShmemInit;
}


/*
 * ClusterVersionShmemInit allocates and initializes the shared memory used for
 * the per-node Citus version map.
 */
void
ClusterVersionShmemInit(void)
{
	bool alreadyInitialized = false;
	HASHCTL info;

	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(NodeCitusVersionHashKey);
	info.entrysize = sizeof(NodeCitusVersionEntry);
	info.hash = NodeCitusVersionHashHash;
	info.match = NodeCitusVersionHashCompare;

	/*
	 * The map has room for citus.max_worker_nodes_tracked entries, for all
	 * databases together. HASH_FIXED_SIZE keeps it from growing into the spare
	 * shared memory that other parts of the server, such as the lock table,
	 * rely on.
	 */
	uint32 hashFlags = (HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_FIXED_SIZE);

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	ClusterVersionControl = (ClusterVersionControlData *)
							ShmemInitStruct("Citus Cluster Version Control",
											sizeof(ClusterVersionControlData),
											&alreadyInitialized);

	if (!alreadyInitialized)
	{
		ClusterVersionControl->trancheName = "Citus Cluster Version Tranche";
		ClusterVersionControl->trancheId =
			LWLockNewTrancheIdCompat(ClusterVersionControl->trancheName);
		LWLockInitialize(&ClusterVersionControl->lock,
						 ClusterVersionControl->trancheId);
	}

	NodeCitusVersionHash = ShmemInitHash("Citus Cluster Version Hash",
										 MaxWorkerNodesTracked, MaxWorkerNodesTracked,
										 &info, hashFlags);

	LWLockRelease(AddinShmemInitLock);

	if (prev_shmem_startup_hook != NULL)
	{
		prev_shmem_startup_hook();
	}
}
