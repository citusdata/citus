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

#include "access/tupdesc.h"
#include "utils/tuplestore.h"

/* shared memory management, called from _PG_init / citus_shmem_request */
extern size_t ClusterVersionShmemSize(void);
extern void InitializeClusterVersionShmem(void);
extern void ClusterVersionShmemInit(void);

/*
 * SetNodeCitusVersion records citusVersion as the loaded Citus version of the
 * node at nodeName:nodePort, as listed in pg_dist_node of the current database,
 * in the node-local shared-memory map, remembering whether this node was in
 * recovery when it looked the version up. Returns false if the map is full.
 */
extern bool SetNodeCitusVersion(const char *nodeName, int32 nodePort,
								int32 citusVersion, bool learnedInRecovery);

/*
 * CitusMinimumClusterVersionNum returns the smallest loaded Citus version among
 * the active nodes that the queries of the connection read from (the
 * primaries, or with citus.use_secondary_nodes set to 'always' the secondaries
 * of citus.cluster_name), derived from the shared-memory map; the local node
 * always contributes its own compiled version. If allKnown is not NULL it is set
 * to false when the version of any of these nodes is not known for its current
 * endpoint (e.g. on a hot standby while rechecks are disabled, or when the
 * connection reads from other nodes than the settings of the server select),
 * in which case the returned value only covers the nodes whose versions are
 * known, and can be higher than the version of a node that is not known.
 * Callers that gate features should use CitusClusterVersionAtLeast() instead,
 * which returns false then.
 *
 * The versions are those of the loaded Citus libraries, i.e. CITUS_VERSION_NUM,
 * not those of the installed extension, which can be one minor version behind
 * until ALTER EXTENSION citus UPDATE runs on a node. A version thus tells which
 * code a node runs, but not that it has the SQL objects of that version, e.g.
 * new functions: callers that call those on other nodes have to check that
 * they exist there.
 */
extern int32 CitusMinimumClusterVersionNum(bool *allKnown);

/*
 * CitusClusterVersionAtLeast returns whether every node that
 * CitusMinimumClusterVersionNum() covers is known to have loaded at least the
 * Citus version versionNum, encoded like CITUS_VERSION_NUM, e.g. 150100 for
 * 15.1.0, and false while the version of any of them is not known. Code that
 * uses a feature only if every node supports it should check this.
 */
extern bool CitusClusterVersionAtLeast(int32 versionNum);

/* maintenance daemon entry point, called on every iteration */
extern void AnnounceLocalCitusVersion(void);

/*
 * StoreNodeCitusVersions adds a row for every entry of the map, of every
 * database, to tupleStore. Tests use it to inspect the map.
 */
extern void StoreNodeCitusVersions(Tuplestorestate *tupleStore,
								   TupleDesc tupleDescriptor);

/* GUC: ms between rechecks of the version of a known peer, 0 or -1 disables */
extern int ClusterVersionRecheckInterval;

/* GUC: whether the maintenance daemon tracks the Citus versions of other nodes */
extern bool EnableClusterVersionTracking;

#endif /* CLUSTER_VERSION_H */
