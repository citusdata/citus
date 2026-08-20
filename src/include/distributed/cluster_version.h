/*-------------------------------------------------------------------------
 *
 * cluster_version.h
 *	  Declarations for tracking the Citus version running across the cluster
 *	  in node-local shared memory.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef CLUSTER_VERSION_H
#define CLUSTER_VERSION_H

#include "postgres.h"

/* shared memory management, called from _PG_init / citus_shmem_request */
extern size_t ClusterVersionShmemSize(void);
extern void InitializeClusterVersionShmem(void);
extern void ClusterVersionShmemInit(void);

/*
 * SetNodeCitusVersion records citusVersion as the loaded Citus version of the
 * node identified by nodeId in the node-local shared-memory map.
 */
extern void SetNodeCitusVersion(int32 nodeId, int32 citusVersion);

/*
 * CitusMinimumClusterVersionNum returns the smallest loaded Citus version among
 * the active primary nodes, derived from the shared-memory map; the local node
 * always contributes its own compiled version. If allKnown is not NULL it is set
 * to false when some active peer has not reported its version yet, which callers
 * that gate features should treat as "not satisfied".
 */
extern int32 CitusMinimumClusterVersionNum(bool *allKnown);

/* maintenance daemon entry points */
extern bool ClusterVersionRefreshNeeded(void);
extern void AnnounceLocalCitusVersion(void);

/* called from the pg_dist_node relcache invalidation callback */
extern void SignalClusterVersionRefresh(void);

#endif /* CLUSTER_VERSION_H */
