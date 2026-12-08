/*-------------------------------------------------------------------------
 *
 * table_acl_replay.c
 *    Privileged publication of an ACL snapshot to its receiving transaction.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "funcapi.h"
#include "libpq-fe.h"
#include "miscadmin.h"

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "nodes/makefuncs.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/spin.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/uuid.h"
#include "utils/varlena.h"

#include "distributed/backend_data.h"
#include "distributed/citus_safe_lib.h"
#include "distributed/listutils.h"
#include "distributed/local_executor.h"
#include "distributed/metadata_cache.h"
#include "distributed/metadata_utility.h"
#include "distributed/relay_utility.h"
#include "distributed/remote_commands.h"
#include "distributed/remote_transaction.h"
#include "distributed/table_acl_replay.h"
#include "distributed/version_compat.h"

typedef enum TableAclReplayState
{
	ACL_REPLAY_WAITING,
	ACL_REPLAY_PUBLISHING,
	ACL_REPLAY_APPROVED,
	ACL_REPLAY_INVALID
} TableAclReplayState;

typedef struct TableAclReplay
{
	slock_t mutex;
	pg_uuid_t requestId;
	Oid databaseId;
	Oid userId;
	Oid relationId;
	int processId;
	LocalTransactionId transactionId;
	AttrNumber attributeNumber;
	int payloadSize;
	TableAclReplayState state;
	dsm_handle payloadHandle;
} TableAclReplay;

typedef struct TableAclPublication
{
	TableAclReplay *request;
	dsm_handle payloadHandle;
} TableAclPublication;

static dsm_segment *PendingTableAclReplay = NULL;
static SubTransactionId TableAclReplaySubId = InvalidSubTransactionId;

static void ReleaseTableAclReplay(dsm_segment *segment, Datum arg);
static void AbortTableAclPublication(int code, Datum arg);

PG_FUNCTION_INFO_V1(worker_prepare_table_acl);
PG_FUNCTION_INFO_V1(worker_publish_table_acl);
PG_FUNCTION_INFO_V1(worker_consume_table_acl);


/*
 * prepare an ACL request in the connection's open transaction and publish the
 * snapshot with superuser privileges; return SQL to consume it on the same
 * connection in the same transaction
 */
char *
PrepareRemoteTableAcl(MultiConnection *connection, TableAclCommand *command)
{
	if (PQtransactionStatus(connection->pgConn) != PQTRANS_INTRANS)
	{
		ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
						errmsg("table ACL restoration requires "
							   "the creating transaction")));
	}

	char *snapshot = quote_literal_cstr(command->acl);
	char *prepareCommand = psprintf(
		"SELECT * FROM citus_internal.worker_prepare_table_acl("
		"%s, %s, " UINT64_FORMAT ", pg_catalog.octet_length(%s::text))",
		quote_literal_cstr(command->relationName),
		command->attributeName == NULL ? "NULL" :
		quote_literal_cstr(command->attributeName),
		command->shardId, snapshot);

	if (SendRemoteCommand(connection, prepareCommand) == 0)
	{
		ReportConnectionError(connection, ERROR);
	}
	pfree(prepareCommand);

	PGresult *result = GetRemoteCommandResult(connection, true);
	if (!IsResponseOK(result))
	{
		const char *sqlState = result == NULL ? NULL :
							   PQresultErrorField(result, PG_DIAG_SQLSTATE);
		if (sqlState != NULL && strcmp(sqlState, "42883") == 0)
		{
			PQclear(result);
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("this node cannot restore table ACL grantors"),
							errhint("Run ALTER EXTENSION citus UPDATE on this node "
									"before retrying.")));
		}
		ReportResultError(connection, result, ERROR);
	}
	if (PQntuples(result) != 1 || PQnfields(result) != 3 ||
		PQgetisnull(result, 0, 0) || PQgetisnull(result, 0, 1) ||
		PQgetisnull(result, 0, 2))
	{
		PQclear(result);
		ereport(ERROR, (errmsg("invalid response while preparing "
							   "table ACL restoration")));
	}

	char *publishCommand = psprintf(
		"SELECT citus_internal.worker_publish_table_acl("
		"%s::bigint, %s::uuid, %s::integer, %s)",
		quote_literal_cstr(PQgetvalue(result, 0, 0)),
		quote_literal_cstr(PQgetvalue(result, 0, 1)),
		quote_literal_cstr(PQgetvalue(result, 0, 2)), snapshot);
	pfree(snapshot);
	PQclear(result);
	ForgetResults(connection);

	if (strcmp(connection->user, CitusExtensionOwnerName()) == 0)
	{
		ExecuteCriticalRemoteCommand(connection, publishCommand);
		pfree(publishCommand);
		return "SELECT citus_internal.worker_consume_table_acl()";
	}

	MultiConnection *publisher = GetNodeUserDatabaseConnection(
		OUTSIDE_TRANSACTION, connection->hostname, connection->port,
		CitusExtensionOwnerName(), connection->database);
	ClaimConnectionExclusively(publisher);
	PG_TRY();
	{
		ExecuteCriticalRemoteCommand(publisher, publishCommand);
	}
	PG_FINALLY();
	{
		UnclaimConnection(publisher);
	}
	PG_END_TRY();
	pfree(publishCommand);

	return "SELECT citus_internal.worker_consume_table_acl()";
}


/*
 * execute DDL commands in order, using privileged publication for ACL snapshots
 * the connection must have an open transaction, which the caller commits or rolls back
 */
void
ExecuteTableDDLCommands(MultiConnection *connection, List *commands)
{
	Assert(PQtransactionStatus(connection->pgConn) == PQTRANS_INTRANS);

	TableDDLCommand *command = NULL;
	foreach_declared_ptr(command, commands)
	{
		bool aclCommand = command->type == TABLE_DDL_COMMAND_ACL;
		const char *sql = aclCommand ? PrepareRemoteTableAcl(connection, command->acl) :
						  GetTableDDLCommand(command);
		ExecuteCriticalRemoteCommand(connection, sql);
	}
}


/*
 * execute a DDL command locally, restoring ACL snapshots through ApplyTableAcl
 * instead of the utility-command path
 */
void
ExecuteTableDDLCommandLocally(TableDDLCommand *command)
{
	if (command->type != TABLE_DDL_COMMAND_ACL)
	{
		ExecuteUtilityCommand(GetTableDDLCommand(command));
		return;
	}

	TableAclCommand *aclCommand = command->acl;
	RangeVar *relation = makeRangeVarFromNameList(
		textToQualifiedNameList(cstring_to_text(aclCommand->relationName)));
	if (aclCommand->shardId != 0)
	{
		AppendShardIdToName(&relation->relname, aclCommand->shardId);
	}
	Oid relationId = RangeVarGetRelid(relation, AccessShareLock, false);
	Acl *acl = DatumGetAclP(OidInputFunctionCall(F_ARRAY_IN, aclCommand->acl,
												 ACLITEMOID, -1));
	ApplyTableAcl(relationId, aclCommand->attributeName, acl);
	pfree(acl);
}


/*
 * check ownership and lock the target, then prepare an ACL request for this
 * user and transaction; return its shared-memory handle, UUID and backend PID
 * record the expected snapshot size without storing an ACL yet
 */
Datum
worker_prepare_table_acl(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);
	PreventCommandIfReadOnly("GRANT");
	PreventCommandIfParallelMode("GRANT");

	if (PG_ARGISNULL(0) || PG_ARGISNULL(2) || PG_ARGISNULL(3))
	{
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("relation, shard ID and snapshot size must not be null")));
	}

	if (InSecurityRestrictedOperation() || PendingTableAclReplay != NULL)
	{
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("cannot prepare a table ACL restoration "
							   "in this context")));
	}

	int payloadSize = PG_GETARG_INT32(3);
	if (payloadSize <= 0 ||
		(Size) payloadSize >= MaxAllocSize)
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid table ACL snapshot size")));
	}

	RangeVar *relation = makeRangeVarFromNameList(
		textToQualifiedNameList(PG_GETARG_TEXT_PP(0)));
	uint64 shardId = PG_GETARG_INT64(2);
	if (shardId != 0)
	{
		AppendShardIdToName(&relation->relname, shardId);
	}

	Oid relationId = RangeVarGetRelid(relation, AccessShareLock, false);
	EnsureTableOwner(relationId);

	AttrNumber attributeNumber = InvalidAttrNumber;
	if (!PG_ARGISNULL(1))
	{
		char *columnName = text_to_cstring(PG_GETARG_TEXT_PP(1));
		attributeNumber = get_attnum(relationId, columnName);
		if (attributeNumber == InvalidAttrNumber)
		{
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN),
							errmsg("column \"%s\" does not exist", columnName)));
		}
	}

	TupleDesc tupleDescriptor = NULL;
	if (get_call_result_type(fcinfo, NULL, &tupleDescriptor) != TYPEFUNC_COMPOSITE)
	{
		elog(ERROR, "table ACL preparation requires a composite result");
	}

	dsm_segment *segment = dsm_create(sizeof(TableAclReplay), 0);
	TableAclReplay *request = dsm_segment_address(segment);
	memset(request, 0, sizeof(TableAclReplay));
	SpinLockInit(&request->mutex);
	if (!pg_strong_random(request->requestId.data, UUID_LEN))
	{
		elog(ERROR, "could not generate a table ACL request identifier");
	}
	request->databaseId = MyDatabaseId;
	request->userId = GetUserId();
	request->relationId = relationId;
	request->processId = MyProcPid;
	request->transactionId = GetMyProcLocalTransactionId();
	request->attributeNumber = attributeNumber;
	request->payloadSize = payloadSize;
	request->state = ACL_REPLAY_WAITING;
	request->payloadHandle = DSM_HANDLE_INVALID;

	/*
	 * Keep the receiving backend attached between SQL commands. Unlike a pinned
	 * segment, this mapping cannot outlive backend exit. No global registry is needed.
	 */
	on_dsm_detach(segment, ReleaseTableAclReplay, (Datum) 0);
	dsm_pin_mapping(segment);
	PendingTableAclReplay = segment;
	TableAclReplaySubId = GetCurrentSubTransactionId();

	Datum values[3] = {
		Int64GetDatum(dsm_segment_handle(segment)),
		UUIDPGetDatum(&request->requestId),
		Int32GetDatum(MyProcPid)
	};
	bool nulls[3] = { false, false, false };
	HeapTuple result = heap_form_tuple(BlessTupleDesc(tupleDescriptor), values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(result));
}


/*
 * publish a snapshot to a matching request without looking up its uncommitted target
 * both the current and session user must be superusers
 */
Datum
worker_publish_table_acl(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);
	if (!superuser() || !superuser_arg(GetSessionUserId()) ||
		InSecurityRestrictedOperation())
	{
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						errmsg("permission denied to publish a table ACL snapshot")));
	}

	int64 handle = PG_GETARG_INT64(0);
	if (handle <= 0 || handle > PG_UINT32_MAX)
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid table ACL request handle")));
	}

	pg_uuid_t *requestId = PG_GETARG_UUID_P(1);
	int processId = PG_GETARG_INT32(2);
	text *payload = PG_GETARG_TEXT_PP(3);
	int payloadSize = VARSIZE_ANY_EXHDR(payload);
	dsm_segment *segment = dsm_find_mapping((dsm_handle) handle);
	bool attached = segment == NULL;
	if (attached)
	{
		segment = dsm_attach((dsm_handle) handle);
	}
	if (segment == NULL ||
		dsm_segment_map_length(segment) < sizeof(TableAclReplay))
	{
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("table ACL request is no longer available")));
	}

	TableAclReplay *request = dsm_segment_address(segment);

	/* Immutable fields can be checked before accessing the shared mutex. */
	if (memcmp(&request->requestId, requestId, sizeof(pg_uuid_t)) != 0 ||
		request->databaseId != MyDatabaseId || request->processId != processId ||
		request->payloadSize != payloadSize)
	{
		if (attached)
		{
			dsm_detach(segment);
		}
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("table ACL request does not match the receiver")));
	}

	TableAclPublication *publication = palloc0(sizeof(TableAclPublication));
	publication->request = request;
	publication->payloadHandle = DSM_HANDLE_INVALID;

	SpinLockAcquire(&request->mutex);
	bool waiting = request->state == ACL_REPLAY_WAITING;
	if (waiting)
	{
		request->state = ACL_REPLAY_PUBLISHING;
	}
	SpinLockRelease(&request->mutex);

	if (!waiting)
	{
		if (attached)
		{
			dsm_detach(segment);
		}
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("table ACL request is not awaiting publication")));
	}

	/*
	 * Until publication transfers the pin to the receiver, error or backend-exit
	 * cleanup must release it. Never allocate or copy while holding the spinlock.
	 */
	PG_ENSURE_ERROR_CLEANUP(AbortTableAclPublication, PointerGetDatum(publication));
	{
		dsm_segment *payloadSegment = dsm_create((Size) payloadSize + 1, 0);
		char *snapshot = dsm_segment_address(payloadSegment);
		memcpy_s(snapshot, payloadSize + 1, VARDATA_ANY(payload), payloadSize);
		snapshot[payloadSize] = '\0';
		dsm_pin_segment(payloadSegment);
		publication->payloadHandle = dsm_segment_handle(payloadSegment);

		SpinLockAcquire(&request->mutex);
		bool valid = request->state == ACL_REPLAY_PUBLISHING;
		if (valid)
		{
			request->payloadHandle = publication->payloadHandle;
			publication->payloadHandle = DSM_HANDLE_INVALID;
			request->state = ACL_REPLAY_APPROVED;
		}
		SpinLockRelease(&request->mutex);

		if (!valid)
		{
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("table ACL request expired during publication")));
		}
		dsm_detach(payloadSegment);
	}
	PG_END_ENSURE_ERROR_CLEANUP(AbortTableAclPublication, PointerGetDatum(publication));
	pfree(publication);

	if (attached)
	{
		dsm_detach(segment);
	}

	PG_RETURN_VOID();
}


/*
 * restore this backend's approved snapshot once, as the user and transaction
 * that prepared it; SQL callers cannot supply the target or snapshot
 */
Datum
worker_consume_table_acl(PG_FUNCTION_ARGS)
{
	CheckCitusVersion(ERROR);
	if (PendingTableAclReplay == NULL || InSecurityRestrictedOperation())
	{
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("no authorized table ACL restoration")));
	}

	TableAclReplay *request = dsm_segment_address(PendingTableAclReplay);
	LocalTransactionId transactionId = GetMyProcLocalTransactionId();
	Oid userId = GetUserId();
	SpinLockAcquire(&request->mutex);
	bool approved = request->state == ACL_REPLAY_APPROVED &&
					request->userId == userId &&
					request->transactionId == transactionId;
	if (approved)
	{
		request->state = ACL_REPLAY_INVALID;
	}
	SpinLockRelease(&request->mutex);

	if (!approved)
	{
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("no authorized table ACL restoration")));
	}

	Oid relationId = request->relationId;
	AttrNumber attributeNumber = request->attributeNumber;
	char *payload = NULL;
	dsm_segment *volatile payloadSegment = NULL;
	PG_TRY();
	{
		payloadSegment = dsm_attach(request->payloadHandle);
		if (payloadSegment == NULL ||
			dsm_segment_map_length(payloadSegment) < (Size) request->payloadSize + 1)
		{
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("table ACL snapshot is no longer available")));
		}
		payload = pnstrdup(dsm_segment_address(payloadSegment), request->payloadSize);
	}
	PG_FINALLY();
	{
		if (payloadSegment != NULL)
		{
			dsm_detach(payloadSegment);
		}
		ResetTableAclReplay();
	}
	PG_END_TRY();

	char *columnName = attributeNumber == InvalidAttrNumber ? NULL :
					   get_attname(relationId, attributeNumber, false);
	Acl *acl = DatumGetAclP(OidInputFunctionCall(F_ARRAY_IN, payload, ACLITEMOID, -1));
	ApplyTableAcl(relationId, columnName, acl);
	pfree(acl);
	pfree(payload);
	PG_RETURN_VOID();
}


/*
 * clear the pending request and detach its shared-memory mapping
 * the detach callback invalidates the request and releases any published snapshot
 */
void
ResetTableAclReplay(void)
{
	if (PendingTableAclReplay == NULL)
	{
		return;
	}

	dsm_segment *segment = PendingTableAclReplay;
	PendingTableAclReplay = NULL;
	TableAclReplaySubId = InvalidSubTransactionId;
	dsm_detach(segment);
}


/*
 * invalidate the request and release its snapshot when the mapping is detached
 * this callback also runs on backend exit
 */
static void
ReleaseTableAclReplay(dsm_segment *segment, Datum arg)
{
	TableAclReplay *request = dsm_segment_address(segment);
	SpinLockAcquire(&request->mutex);
	request->state = ACL_REPLAY_INVALID;
	dsm_handle payloadHandle = request->payloadHandle;
	request->payloadHandle = DSM_HANDLE_INVALID;
	SpinLockRelease(&request->mutex);

	if (payloadHandle != DSM_HANDLE_INVALID)
	{
		dsm_unpin_segment(payloadHandle);
	}
}


/*
 * invalidate an unfinished publication and release the publisher's snapshot
 * on error or backend exit
 */
static void
AbortTableAclPublication(int code, Datum arg)
{
	TableAclPublication *publication = (TableAclPublication *) DatumGetPointer(arg);
	TableAclReplay *request = publication->request;
	SpinLockAcquire(&request->mutex);
	if (request->state == ACL_REPLAY_PUBLISHING)
	{
		request->state = ACL_REPLAY_INVALID;
	}
	SpinLockRelease(&request->mutex);

	if (publication->payloadHandle != DSM_HANDLE_INVALID)
	{
		dsm_unpin_segment(publication->payloadHandle);
		publication->payloadHandle = DSM_HANDLE_INVALID;
	}
}


/*
 * transfer the pending request to the parent on subtransaction commit
 * discard it on subtransaction abort
 */
void
AtSubXactTableAclReplay(SubTransactionId subId, SubTransactionId parentSubId,
						bool commit)
{
	if (PendingTableAclReplay != NULL && TableAclReplaySubId == subId)
	{
		if (commit)
		{
			TableAclReplaySubId = parentSubId;
		}
		else
		{
			ResetTableAclReplay();
		}
	}
}
