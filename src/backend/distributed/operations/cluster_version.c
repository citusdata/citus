/*-------------------------------------------------------------------------
 *
 * cluster_version.c
 *
 * Tracks the Citus version running across the whole cluster without any
 * catalog changes.
 *
 * Every node keeps a node-local shared-memory map of nodeId -> loaded Citus
 * version. Because a node's loaded version only changes when it loads a new
 * library (which requires a restart), each node's maintenance daemon announces
 * its own version to every peer once at startup (and again whenever pg_dist_node
 * changes), learning the peers' versions in the same round-trip. There is no
 * periodic recomputation: version changes are restart events, so the announce
 * from the (re)started node keeps every node's map current.
 *
 * citus_minimum_cluster_version() then derives the cluster-wide minimum from the
 * local map with no fan-out, so it can be answered on every node.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "fmgr.h"
#include "miscadmin.h"

#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/builtins.h"

#include "citus_version.h"

#include "distributed/backend_data.h"
#include "distributed/cluster_version.h"
#include "distributed/connection_management.h"
#include "distributed/coordinator_protocol.h"
#include "distributed/listutils.h"
#include "distributed/lock_graph.h"
#include "distributed/metadata_cache.h"
#include "distributed/metadata_utility.h"
#include "distributed/remote_commands.h"
#include "distributed/worker_manager.h"

#define EXCHANGE_NODE_VERSION_COMMAND \
	"SELECT citus_internal.exchange_node_version(%d, %d)"


/* hash entry: nodeId -> loaded Citus version */
typedef struct NodeCitusVersionEntry
{
	int32 nodeId;               /* hash key, must be the first field */
	int32 citusVersion;
} NodeCitusVersionEntry;

/* control struct guarding the shared-memory map */
typedef struct ClusterVersionControlData
{
	int trancheId;
	char *trancheName;
	LWLock lock;
} ClusterVersionControlData;


static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static ClusterVersionControlData *ClusterVersionControl = NULL;
static HTAB *NodeCitusVersionHash = NULL;

/*
 * Process-local flag set by the pg_dist_node invalidation callback and read by
 * the maintenance daemon. Starts true so the daemon announces once at startup.
 */
static volatile sig_atomic_t clusterVersionRefreshNeeded = true;


PG_FUNCTION_INFO_V1(citus_version_num);
PG_FUNCTION_INFO_V1(citus_minimum_cluster_version);
PG_FUNCTION_INFO_V1(citus_internal_exchange_node_version);

static text * CitusVersionNumToText(int32 versionNum);
static void PruneStaleNodeVersions(List *activeNodeList);
static bool NodeIdInList(List *nodeList, int32 nodeId);
static bool ExchangeCitusVersionWithPeer(WorkerNode *peer, int32 localNodeId,
										 int32 *peerVersion);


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
 * version among the active primary nodes, formatted as "major.minor.patch". It
 * is served from the node-local shared-memory map, so there is no fan-out and it
 * can be answered on every node. Peers whose version is not known yet are
 * ignored for this (informational) value; the local node always contributes.
 */
Datum
citus_minimum_cluster_version(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	int32 minimumVersion = CitusMinimumClusterVersionNum(NULL);

	PG_RETURN_TEXT_P(CitusVersionNumToText(minimumVersion));
}


/*
 * citus_internal_exchange_node_version is the internal UDF a node's maintenance
 * daemon calls on each peer to announce its own loaded version. The receiver
 * records the sender's version in its map and returns its own loaded version, so
 * a single round-trip syncs both directions.
 */
Datum
citus_internal_exchange_node_version(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	/* only called by superuser over an internal connection */
	EnsureSuperUser();

	int32 senderNodeId = PG_GETARG_INT32(0);
	int32 senderVersion = PG_GETARG_INT32(1);

	SetNodeCitusVersion(senderNodeId, senderVersion);

	PG_RETURN_INT32(CITUS_VERSION_NUM);
}


/*
 * CitusMinimumClusterVersionNum walks the active primary nodes and returns the
 * smallest loaded Citus version among them, reading remote versions from the
 * shared-memory map. The local node is answered from CITUS_VERSION_NUM. If
 * allKnown is not NULL, it is set to false when any active peer's version is not
 * known yet, so feature-gating callers can fail safe.
 */
int32
CitusMinimumClusterVersionNum(bool *allKnown)
{
	int32 localNodeId = GetLocalNodeId();
	List *nodeList = ActivePrimaryNodeList(NoLock);

	int32 minimumVersion = CITUS_VERSION_NUM;
	bool everythingKnown = true;

	LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);

	WorkerNode *workerNode = NULL;
	foreach_declared_ptr(workerNode, nodeList)
	{
		if (workerNode->nodeId == localNodeId)
		{
			/* local node contributes its own compiled version */
			continue;
		}

		bool found = false;
		NodeCitusVersionEntry *entry =
			hash_search(NodeCitusVersionHash, &workerNode->nodeId, HASH_FIND, &found);

		if (!found || entry == NULL || entry->citusVersion <= 0)
		{
			everythingKnown = false;
			continue;
		}

		if (entry->citusVersion < minimumVersion)
		{
			minimumVersion = entry->citusVersion;
		}
	}

	LWLockRelease(&ClusterVersionControl->lock);

	if (allKnown != NULL)
	{
		*allKnown = everythingKnown;
	}

	return minimumVersion;
}


/*
 * SetNodeCitusVersion records citusVersion for nodeId in the shared-memory map.
 * If the map is full we simply skip it; the node then stays "unknown", which is
 * the safe answer for feature gating.
 */
void
SetNodeCitusVersion(int32 nodeId, int32 citusVersion)
{
	if (nodeId <= 0 || NodeCitusVersionHash == NULL)
	{
		return;
	}

	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	bool found = false;
	NodeCitusVersionEntry *entry =
		hash_search(NodeCitusVersionHash, &nodeId, HASH_ENTER_NULL, &found);
	if (entry != NULL)
	{
		entry->nodeId = nodeId;
		entry->citusVersion = citusVersion;
	}

	LWLockRelease(&ClusterVersionControl->lock);
}


/*
 * ClusterVersionRefreshNeeded returns whether the daemon should (re)run the
 * version announce, e.g. at startup or after pg_dist_node changed.
 */
bool
ClusterVersionRefreshNeeded(void)
{
	return clusterVersionRefreshNeeded;
}


/*
 * SignalClusterVersionRefresh asks the daemon to re-run the announce. It is
 * called from the pg_dist_node relcache invalidation callback, so a racy set
 * without a lock is fine; the worst case is one extra announce.
 */
void
SignalClusterVersionRefresh(void)
{
	clusterVersionRefreshNeeded = true;
}


/*
 * AnnounceLocalCitusVersion announces this node's loaded Citus version to every
 * active peer that we do not know yet and records their versions in return.
 * Known peers are skipped, because a peer re-announces to us when it restarts
 * (the only way its version can change). The refresh flag is cleared once every
 * active peer has been reached, and left set to retry otherwise. Must run inside
 * a transaction.
 */
void
AnnounceLocalCitusVersion(void)
{
	int32 localNodeId = GetLocalNodeId();
	if (localNodeId <= 0 ||
		localNodeId == GLOBAL_PID_NODE_ID_FOR_NODES_NOT_IN_METADATA)
	{
		/*
		 * Coordinator not added to the metadata: nothing to announce, local
		 * reads still fold in the local version, so stop. A worker whose
		 * metadata is not synced yet keeps the flag set to retry.
		 */
		if (IsCoordinator())
		{
			clusterVersionRefreshNeeded = false;
		}
		return;
	}

	List *nodeList = ActivePrimaryNodeList(NoLock);

	/* drop entries for nodes that are no longer active to bound the map */
	PruneStaleNodeVersions(nodeList);

	bool reachedAllPeers = true;
	WorkerNode *peer = NULL;
	foreach_declared_ptr(peer, nodeList)
	{
		if (peer->nodeId == localNodeId)
		{
			continue;
		}

		LWLockAcquire(&ClusterVersionControl->lock, LW_SHARED);
		bool alreadyKnown = false;
		hash_search(NodeCitusVersionHash, &peer->nodeId, HASH_FIND, &alreadyKnown);
		LWLockRelease(&ClusterVersionControl->lock);

		if (alreadyKnown)
		{
			continue;
		}

		int32 peerVersion = 0;
		if (ExchangeCitusVersionWithPeer(peer, localNodeId, &peerVersion))
		{
			SetNodeCitusVersion(peer->nodeId, peerVersion);
		}
		else
		{
			reachedAllPeers = false;
		}
	}

	if (reachedAllPeers)
	{
		clusterVersionRefreshNeeded = false;
	}
}


/*
 * ExchangeCitusVersionWithPeer runs citus_internal.exchange_node_version() on the
 * peer, telling it our version and receiving its version. Best-effort: returns
 * false (without raising) if the peer could not be reached.
 */
static bool
ExchangeCitusVersionWithPeer(WorkerNode *peer, int32 localNodeId, int32 *peerVersion)
{
	int connectionFlags = 0;
	MultiConnection *connection = GetNodeConnection(connectionFlags,
												   peer->workerName,
												   peer->workerPort);

	char *command = psprintf(EXCHANGE_NODE_VERSION_COMMAND, localNodeId,
							 CITUS_VERSION_NUM);

	PGresult *result = NULL;
	int executionResult = ExecuteOptionalRemoteCommand(connection, command, &result);

	if (executionResult != RESPONSE_OKAY || result == NULL || PQntuples(result) != 1)
	{
		PQclear(result);
		ForgetResults(connection);
		return false;
	}

	*peerVersion = (int32) ParseIntField(result, 0, 0);

	PQclear(result);
	ForgetResults(connection);

	return true;
}


/*
 * PruneStaleNodeVersions removes map entries for nodes that are no longer in the
 * active primary node list. Stale entries are harmless for reads (they are not
 * in the active list) but we prune them to keep the fixed-size map from filling
 * up over many node add/remove cycles.
 */
static void
PruneStaleNodeVersions(List *activeNodeList)
{
	LWLockAcquire(&ClusterVersionControl->lock, LW_EXCLUSIVE);

	List *staleNodeIds = NIL;
	HASH_SEQ_STATUS status;
	hash_seq_init(&status, NodeCitusVersionHash);

	NodeCitusVersionEntry *entry = NULL;
	while ((entry = (NodeCitusVersionEntry *) hash_seq_search(&status)) != NULL)
	{
		if (!NodeIdInList(activeNodeList, entry->nodeId))
		{
			staleNodeIds = lappend_int(staleNodeIds, entry->nodeId);
		}
	}

	ListCell *staleCell = NULL;
	foreach(staleCell, staleNodeIds)
	{
		int32 staleNodeId = lfirst_int(staleCell);
		hash_search(NodeCitusVersionHash, &staleNodeId, HASH_REMOVE, NULL);
	}

	LWLockRelease(&ClusterVersionControl->lock);

	list_free(staleNodeIds);
}


/*
 * NodeIdInList returns whether nodeId is present in a list of WorkerNode.
 */
static bool
NodeIdInList(List *nodeList, int32 nodeId)
{
	WorkerNode *workerNode = NULL;
	foreach_declared_ptr(workerNode, nodeList)
	{
		if (workerNode->nodeId == nodeId)
		{
			return true;
		}
	}

	return false;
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
	info.keysize = sizeof(int32);
	info.entrysize = sizeof(NodeCitusVersionEntry);
	uint32 hashFlags = (HASH_ELEM | HASH_BLOBS);

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	ClusterVersionControl = (ClusterVersionControlData *)
							ShmemInitStruct("Citus Cluster Version Control",
											sizeof(ClusterVersionControlData),
											&alreadyInitialized);

	if (!alreadyInitialized)
	{
		ClusterVersionControl->trancheId = LWLockNewTrancheId();
		ClusterVersionControl->trancheName = "Citus Cluster Version Tranche";
		LWLockRegisterTranche(ClusterVersionControl->trancheId,
							  ClusterVersionControl->trancheName);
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
