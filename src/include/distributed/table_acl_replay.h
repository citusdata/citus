/*-------------------------------------------------------------------------
 *
 * table_acl_replay.h
 *    Transaction-scoped authorization for restoring table ACL snapshots.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef TABLE_ACL_REPLAY_H
#define TABLE_ACL_REPLAY_H

#include "access/xact.h"
#include "utils/acl.h"

#include "distributed/connection_management.h"
#include "distributed/coordinator_protocol.h"

extern void ApplyTableAcl(Oid relationId, const char *columnName, Acl *newAcl);
extern char * PrepareRemoteTableAcl(MultiConnection *connection,
									TableAclCommand *command);
extern void ExecuteTableDDLCommandLocally(TableDDLCommand *command);
extern void ExecuteTableDDLCommands(MultiConnection *connection, List *commands);
extern void ResetTableAclReplay(void);
extern void AtSubXactTableAclReplay(SubTransactionId subId,
									SubTransactionId parentSubId, bool commit);

#endif /* TABLE_ACL_REPLAY_H */
