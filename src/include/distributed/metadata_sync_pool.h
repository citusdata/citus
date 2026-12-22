/*-------------------------------------------------------------------------
 *
 * metadata_sync_pool.h
 *	  Type and function declarations for sending command lists to a node over
 *	  multiple connections during nontransactional metadata sync.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef METADATA_SYNC_POOL_H
#define METADATA_SYNC_POOL_H

#include "nodes/pg_list.h"

typedef struct MetadataSyncPool MetadataSyncPool;

extern List * CreateMetadataSyncPoolList(List *workerNodeList, List *bareConnectionList,
										 int connectionsPerNode);
extern void CloseMetadataSyncPoolList(List *poolList);
extern bool SendCommandOverMetadataSyncPool(MetadataSyncPool *pool,
											const char *commandString,
											bool onlyOverFirstConnection);
extern bool FinishMetadataSyncPoolCommands(MetadataSyncPool *pool);

#endif /* METADATA_SYNC_POOL_H */
