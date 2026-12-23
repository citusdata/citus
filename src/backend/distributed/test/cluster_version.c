/*-------------------------------------------------------------------------
 *
 * test/src/cluster_version.c
 *
 * This file contains functions to inspect and change the node-local map of the
 * loaded Citus versions of the other nodes.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "fmgr.h"

#include "access/xlog.h"
#include "utils/builtins.h"

#include "distributed/cluster_version.h"
#include "distributed/metadata_cache.h"
#include "distributed/tuplestore.h"

/* exports for SQL callable functions */
PG_FUNCTION_INFO_V1(node_version_map);
PG_FUNCTION_INFO_V1(set_node_citus_version);
PG_FUNCTION_INFO_V1(cluster_version_at_least);


/*
 * node_version_map returns the entries of the node-local version map, of all
 * databases, including the ones of databases that were dropped but not pruned
 * yet.
 */
Datum
node_version_map(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	TupleDesc tupleDescriptor = NULL;
	Tuplestorestate *tupleStore = SetupTuplestore(fcinfo, &tupleDescriptor);

	StoreNodeCitusVersions(tupleStore, tupleDescriptor);

	PG_RETURN_VOID();
}


/*
 * set_node_citus_version records a version for the node at the given endpoint
 * in the current database's part of the map, as if the maintenance daemon had
 * looked it up there. Nodes do not record the versions that their peers
 * announce, so tests use it to plant a stale version.
 */
Datum
set_node_citus_version(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	text *nodeNameText = PG_GETARG_TEXT_P(0);
	int32 nodePort = PG_GETARG_INT32(1);
	int32 citusVersion = PG_GETARG_INT32(2);

	SetNodeCitusVersion(text_to_cstring(nodeNameText), nodePort, citusVersion,
						RecoveryInProgress());

	PG_RETURN_VOID();
}


/*
 * cluster_version_at_least returns what CitusClusterVersionAtLeast(), which C
 * code uses to check a required version, returns for the given version.
 */
Datum
cluster_version_at_least(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);

	int32 versionNum = PG_GETARG_INT32(0);

	PG_RETURN_BOOL(CitusClusterVersionAtLeast(versionNum));
}
