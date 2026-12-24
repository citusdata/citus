/*-------------------------------------------------------------------------
 *
 * worker_transaction.h
 *	  Type and function declarations used in performing transactions across
 *	  workers.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef WORKER_TRANSACTION_H
#define WORKER_TRANSACTION_H

#include "storage/lockdefs.h"

#include "distributed/connection_management.h"
#include "distributed/coordinator_protocol.h"
#include "distributed/worker_manager.h"


/*
 * TargetWorkerSet is used for determining the type of workers that a command
 * is targeted to.
 */
typedef enum TargetWorkerSet
{
	/*
	 * All the active primary nodes in the metadata which have metadata
	 * except the coordinator
	 */
	NON_COORDINATOR_METADATA_NODES,

	/*
	 * All the active primary nodes in the metadata which have metadata
	 * except the local node
	 */
	REMOTE_METADATA_NODES,


	/*
	 * All the active primary nodes in the metadata which have metadata
	 * except the local node and the coordinator
	 */
	REMOTE_NON_COORDINATOR_METADATA_NODES,

	/*
	 * Only the coordinator node
	 */
	ONLY_COORDINATOR_NODE,

	/*
	 * All the active primary nodes in the metadata except the coordinator
	 */
	NON_COORDINATOR_NODES,

	/*
	 * All the active primary nodes in the metadata except the local node
	 */
	REMOTE_NODES,

	/*
	 * All active primary nodes in the metadata
	 */
	ALL_SHARD_NODES,

	/*
	 * All the active primary nodes in the metadata which have metadata
	 * (includes the coodinator if it is added)
	 */
	METADATA_NODES
} TargetWorkerSet;


/* Functions declarations for worker transactions */
extern List * GetWorkerTransactions(void);
extern List * TargetWorkerSetNodeList(TargetWorkerSet targetWorkerSet, LOCKMODE lockMode);
extern void SendCommandToWorker(const char *nodeName, int32 nodePort, const
								char *command);
extern void SendCommandToWorkersAsUser(TargetWorkerSet targetWorkerSet,
									   const char *nodeUser, const char *command);
extern void SendCommandToWorkerAsUser(const char *nodeName, int32 nodePort,
									  const char *nodeUser, const char *command);
extern void SendCommandToRemoteMetadataNodesParams(const char *command,
												   const char *user, int parameterCount,
												   const Oid *parameterTypes,
												   const char *const *parameterValues);
extern void SendCommandToRemoteWorkersWithMetadataParams(const char *command,
														 const char *user, int
														 parameterCount,
														 const Oid *parameterTypes,
														 const char *const *
														 parameterValues);
extern void SendCommandToCoordinatorParams(const char *command,
										   const char *user, int parameterCount,
										   const Oid *parameterTypes,
										   const char *const *parameterValues);
extern bool SendOptionalCommandListToWorkerOutsideTransaction(const char *nodeName,
															  int32 nodePort,
															  const char *nodeUser,
															  List *commandList);
extern bool SendOptionalCommandListToWorkerOutsideTransactionWithConnection(
	MultiConnection *workerConnection,
	List *
	commandList);
extern bool SendOptionalMetadataCommandListToWorkerInCoordinatedTransaction(const
																			char *
																			nodeName,
																			int32
																			nodePort,
																			const char *
																			nodeUser,
																			List *
																			commandList);
extern void SendCommandToWorkersWithMetadata(const char *command);
extern void SendCommandToWorkersWithMetadataViaSuperUser(const char *command);
extern void SendCommandListToWorkersWithMetadata(List *commands);
extern void SendCommandToRemoteNodesWithMetadata(const char *command);
extern void SendCommandToRemoteWorkersWithMetadata(const char *command);
extern void SendCommandToCoordinatorViaSuperUser(const char *command);
extern void SendCommandToCoordinator(const char *command);
extern void SendTableDDLCommandToMetadataNodes(TargetWorkerSet targetWorkerSet,
											   TableDDLCommand *command);
extern void SendCommandToRemoteNodesWithMetadataViaSuperUser(const char *command);
extern void SendCommandListToRemoteNodesWithMetadata(List *commands);
extern void SendBareCommandListToRemoteMetadataNodes(List *commandList);
extern void SendBareCommandListToMetadataWorkers(List *commandList);
extern void EnsureNoModificationsHaveBeenDone(void);
extern void SendCommandListToWorkerOutsideTransaction(const char *nodeName,
													  int32 nodePort,
													  const char *nodeUser,
													  List *commandList);
extern void SendTableDDLCommandsToWorkerOutsideTransaction(const char *nodeName,
														   int32 nodePort,
														   const char *nodeUser,
														   List *commands);
extern void SendCommandListToWorkerOutsideTransactionWithConnection(MultiConnection *
																	workerConnection,
																	List *commandList);
extern void SendCommandListToWorkerListWithBareConnections(List *workerConnections,
														   List *commandList);
extern void SendMetadataCommandListToWorkerListInCoordinatedTransaction(List *
																		workerNodeList,
																		const char *
																		nodeUser,
																		List *
																		commandList);
extern void RemoveWorkerTransaction(const char *nodeName, int32 nodePort);

/* helper functions for worker transactions */
extern bool IsWorkerTransactionActive(void);

extern bool IsWorkerTheCurrentNode(WorkerNode *workerNode);

#endif /* WORKER_TRANSACTION_H */
