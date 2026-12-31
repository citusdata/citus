/*-------------------------------------------------------------------------
 *
 * metadata_sync_pool.c
 *
 * Routines for sending command lists to a node over multiple connections during
 * nontransactional metadata sync.
 *
 * Nontransactional metadata sync sends every command list in a transaction of its
 * own. By default it uses a single connection per node, so that a node executes the
 * lists one after another. When citus.metadata_sync_connections_per_node is greater
 * than 1, the lists that do not depend on each other are distributed over that many
 * connections by using the pools defined here.
 *
 * A list can fail only because the others are running at the same time. For example,
 * two lists can lock the same objects in different orders, or PostgreSQL can pick the
 * same name for the objects that they implicitly create. We cannot foresee all such
 * cases, but the failure rolls back what the list did, except for things that are never
 * rolled back, such as advancing a sequence. So, when a list fails, we wait for the
 * others to finish and then send it again on its own. If it fails again, we report that
 * to the caller, which should then fall back to what we do with a single connection.
 * That way, using more connections is not a reason for metadata sync to fail.
 *
 * A list can also be a single command that commits what it did so far from time to time,
 * if sending it again continues with the rest.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "libpq-fe.h"
#include "miscadmin.h"

#include "access/xact.h"
#include "utils/memutils.h"

#include "distributed/connection_management.h"
#include "distributed/listutils.h"
#include "distributed/metadata_cache.h"
#include "distributed/metadata_sync.h"
#include "distributed/metadata_sync_pool.h"
#include "distributed/remote_commands.h"
#include "distributed/worker_manager.h"
#include "distributed/worker_transaction.h"


/* a connection of the pool and the command list that is running over it, if any */
typedef struct PooledConnection
{
	MultiConnection *connection;

	/* commands that we sent as a single string, NULL if the connection is idle */
	char *commandString;
	bool commandFailed;
} PooledConnection;

/* connections to one node */
struct MetadataSyncPool
{
	PooledConnection *connections;
	int connectionCount;

	/* command strings that failed */
	List *failedCommandStringList;

	/* true if we are sending the failed ones again, one by one */
	bool sendingAgain;

	/* outlives the memory contexts that metadata sync resets after each object */
	MemoryContext context;
};


static void StartCommand(PooledConnection *pooledConnection, char *commandString);
static PooledConnection * WaitForIdleConnection(MetadataSyncPool *pool,
												bool onlyFirstConnection);
static void WaitForAllCommands(MetadataSyncPool *pool);
static List * FinishReadyCommands(MetadataSyncPool *pool);
static bool FinishCommandIfReady(MetadataSyncPool *pool,
								 PooledConnection *pooledConnection);
static void ErrorIfCommandShouldNotBeRepeated(MultiConnection *connection,
											  PGresult *failedResult);


/*
 * CreateMetadataSyncPoolList creates a pool with connectionsPerNode connections for
 * each of the given nodes. The first connection of each pool is the connection to that
 * node in bareConnectionList, the others are established here. A pool gets fewer
 * connections if we would otherwise exceed citus.max_shared_pool_size.
 *
 * DDL propagation is disabled over the additional connections. For the first connections,
 * that is up to the caller.
 */
List *
CreateMetadataSyncPoolList(List *workerNodeList, List *bareConnectionList,
						   int connectionsPerNode)
{
	Assert(list_length(workerNodeList) == list_length(bareConnectionList));

	MemoryContext poolContext = AllocSetContextCreate(TopTransactionContext,
													  "metadata sync pools",
													  ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(poolContext);

	List *poolList = NIL;
	List *additionalConnectionList = NIL;

	WorkerNode *node = NULL;
	MultiConnection *bareConnection = NULL;
	forboth_ptr(node, workerNodeList, bareConnection, bareConnectionList)
	{
		MetadataSyncPool *pool = palloc0(sizeof(MetadataSyncPool));
		pool->context = poolContext;
		pool->connections = palloc0(connectionsPerNode * sizeof(PooledConnection));
		pool->connections[pool->connectionCount++].connection = bareConnection;

		while (pool->connectionCount < connectionsPerNode)
		{
			int connectionFlags = OUTSIDE_TRANSACTION | OPTIONAL_CONNECTION;
			MultiConnection *connection =
				StartNodeUserDatabaseConnection(connectionFlags, node->workerName,
												node->workerPort, CurrentUserName(),
												NULL);
			if (connection == NULL)
			{
				ereport(NOTICE, (errmsg("metadata sync: using %d instead of %d "
										"connections to %s:%d because of "
										"citus.max_shared_pool_size",
										pool->connectionCount, connectionsPerNode,
										node->workerName, node->workerPort)));
				break;
			}

			/* in case of an error, also prevents getting the same connection again */
			ForceConnectionCloseAtTransactionEnd(connection);

			pool->connections[pool->connectionCount++].connection = connection;
			additionalConnectionList = lappend(additionalConnectionList, connection);
		}

		poolList = lappend(poolList, pool);
	}

	FinishConnectionListEstablishment(additionalConnectionList);

	List *connectionList = list_concat_copy(bareConnectionList,
											additionalConnectionList);
	MultiConnection *connection = NULL;
	foreach_declared_ptr(connection, connectionList)
	{
		if (PQstatus(connection->pgConn) != CONNECTION_OK)
		{
			ReportConnectionError(connection, ERROR);
		}
	}

	SendCommandListToWorkerListWithBareConnections(additionalConnectionList,
												   list_make1(DISABLE_DDL_PROPAGATION));

	MemoryContextSwitchTo(oldContext);

	return poolList;
}


/*
 * CloseMetadataSyncPoolList closes all but the first connection of each of the given
 * pools, which should be created together, and frees the pools. No command should be
 * running over them.
 */
void
CloseMetadataSyncPoolList(List *poolList)
{
	if (poolList == NIL)
	{
		return;
	}

	MetadataSyncPool *pool = NULL;
	foreach_declared_ptr(pool, poolList)
	{
		for (int index = 1; index < pool->connectionCount; index++)
		{
			Assert(pool->connections[index].commandString == NULL);
			CloseConnection(pool->connections[index].connection);
		}
	}

	pool = linitial(poolList);
	MemoryContextDelete(pool->context);
}


/*
 * SendCommandOverMetadataSyncPool sends the given command string, which can have multiple
 * commands, over an idle connection of the pool without waiting for it to finish. If
 * there is no idle connection, it first waits for one.
 *
 * Command strings that are sent with onlyOverFirstConnection never run at the same time
 * as each other, but they can run at the same time as the others.
 *
 * The caller should call FinishMetadataSyncPoolCommands() before sending a command that
 * depends on this one.
 *
 * It returns false without sending the command string if one of the previous ones failed
 * again when it was sent on its own.
 */
bool
SendCommandOverMetadataSyncPool(MetadataSyncPool *pool, const char *commandString,
								bool onlyOverFirstConnection)
{
	PooledConnection *pooledConnection =
		WaitForIdleConnection(pool, onlyOverFirstConnection);

	/* do not let the failed ones pile up in memory, also notice early if they fail again */
	if (pool->failedCommandStringList != NIL && !FinishMetadataSyncPoolCommands(pool))
	{
		return false;
	}

	StartCommand(pooledConnection, MemoryContextStrdup(pool->context, commandString));

	return true;
}


/*
 * FinishMetadataSyncPoolCommands waits until all the commands that are sent over the
 * pool finish. Then, it sends the ones that failed again, one by one.
 *
 * It returns false if one of them fails again, after reporting the failure as a warning.
 * No command is running over the pool when this function returns.
 */
bool
FinishMetadataSyncPoolCommands(MetadataSyncPool *pool)
{
	WaitForAllCommands(pool);

	List *commandStringList = pool->failedCommandStringList;
	pool->failedCommandStringList = NIL;
	pool->sendingAgain = true;

	char *commandString = NULL;
	foreach_declared_ptr(commandString, commandStringList)
	{
		StartCommand(&pool->connections[0], commandString);
		WaitForAllCommands(pool);

		if (pool->failedCommandStringList != NIL)
		{
			break;
		}
	}

	list_free(commandStringList);

	bool succeeded = pool->failedCommandStringList == NIL;
	pool->failedCommandStringList = NIL;
	pool->sendingAgain = false;

	return succeeded;
}


/*
 * StartCommand sends the given command string over the given connection, which should be
 * idle. The command string should be allocated in the memory context of the pool.
 */
static void
StartCommand(PooledConnection *pooledConnection, char *commandString)
{
	pooledConnection->commandString = commandString;
	pooledConnection->commandFailed = false;

	if (SendRemoteCommand(pooledConnection->connection, commandString) == 0)
	{
		ReportConnectionError(pooledConnection->connection, ERROR);
	}
}


/*
 * WaitForAllCommands waits until all the commands that are sent over the pool finish.
 */
static void
WaitForAllCommands(MetadataSyncPool *pool)
{
	List *busyConnectionList = NIL;
	while ((busyConnectionList = FinishReadyCommands(pool)) != NIL)
	{
		bool raiseInterrupts = true;
		WaitForAnyConnection(busyConnectionList, raiseInterrupts);
		list_free(busyConnectionList);
	}
}


/*
 * WaitForIdleConnection returns an idle connection of the pool, or the first connection
 * if onlyFirstConnection is true. If it is busy, it waits for it to become idle.
 */
static PooledConnection *
WaitForIdleConnection(MetadataSyncPool *pool, bool onlyFirstConnection)
{
	int candidateCount = onlyFirstConnection ? 1 : pool->connectionCount;

	while (true)
	{
		List *busyConnectionList = FinishReadyCommands(pool);

		for (int index = 0; index < candidateCount; index++)
		{
			if (pool->connections[index].commandString == NULL)
			{
				list_free(busyConnectionList);
				return &pool->connections[index];
			}
		}

		bool raiseInterrupts = true;
		WaitForAnyConnection(busyConnectionList, raiseInterrupts);
		list_free(busyConnectionList);
	}
}


/*
 * FinishReadyCommands calls FinishCommandIfReady() for all connections of the pool and
 * returns the ones that are still busy.
 *
 * We always process all connections, even if the caller waits for a specific one. If we
 * did not read what the node sends over the others, their commands could get stuck while
 * holding a lock that the command we wait for needs.
 */
static List *
FinishReadyCommands(MetadataSyncPool *pool)
{
	List *busyConnectionList = NIL;

	for (int index = 0; index < pool->connectionCount; index++)
	{
		PooledConnection *pooledConnection = &pool->connections[index];

		if (!FinishCommandIfReady(pool, pooledConnection))
		{
			busyConnectionList = lappend(busyConnectionList,
										 pooledConnection->connection);
		}
	}

	return busyConnectionList;
}


/*
 * FinishCommandIfReady processes the results that are received so far, without waiting
 * for more. It returns true if the connection is idle, i.e., it has no command or its
 * command is finished. If the command failed, it is added to failedCommandStringList.
 */
static bool
FinishCommandIfReady(MetadataSyncPool *pool, PooledConnection *pooledConnection)
{
	if (pooledConnection->commandString == NULL)
	{
		return true;
	}

	MultiConnection *connection = pooledConnection->connection;
	PGconn *pgConn = connection->pgConn;

	/* no need to check for errors, they show up as a failed result below */
	PQflush(pgConn);
	PQconsumeInput(pgConn);

	while (!PQisBusy(pgConn))
	{
		PGresult *result = PQgetResult(pgConn);
		if (result == NULL)
		{
			if (pooledConnection->commandFailed)
			{
				MemoryContext oldContext = MemoryContextSwitchTo(pool->context);
				pool->failedCommandStringList =
					lappend(pool->failedCommandStringList,
							pooledConnection->commandString);
				MemoryContextSwitchTo(oldContext);
			}
			else
			{
				pfree(pooledConnection->commandString);
			}

			pooledConnection->commandString = NULL;
			return true;
		}

		if (!IsResponseOK(result))
		{
			ErrorIfCommandShouldNotBeRepeated(connection, result);

			if (!pool->sendingAgain)
			{
				ereport(DEBUG1, (errmsg("metadata sync: a command failed on %s:%d while "
										"others were running, will send it again",
										connection->hostname, connection->port)));
			}
			ReportResultError(connection, result, pool->sendingAgain ? WARNING : DEBUG1);

			pooledConnection->commandFailed = true;
		}

		PQclear(result);
	}

	return false;
}


/*
 * ErrorIfCommandShouldNotBeRepeated raises the given failure as an error if the
 * connection is lost, or if the command is canceled or terminated on the node.
 */
static void
ErrorIfCommandShouldNotBeRepeated(MultiConnection *connection, PGresult *failedResult)
{
	char *sqlState = PQresultErrorField(failedResult, PG_DIAG_SQLSTATE);

	if (sqlState == NULL && PQstatus(connection->pgConn) != CONNECTION_OK)
	{
		PQclear(failedResult);
		ReportConnectionError(connection, ERROR);
	}

	if (PQstatus(connection->pgConn) != CONNECTION_OK ||
		(sqlState != NULL &&
		 ERRCODE_TO_CATEGORY(MAKE_SQLSTATE(sqlState[0], sqlState[1], sqlState[2],
										   sqlState[3], sqlState[4])) ==
		 ERRCODE_OPERATOR_INTERVENTION))
	{
		ReportResultError(connection, failedResult, ERROR);
	}
}
