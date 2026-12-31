/*-------------------------------------------------------------------------
 *
 * large_constant_parameters.h
 *	  Declarations for sending large constants to shards as query parameters.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef LARGE_CONSTANT_PARAMETERS_H
#define LARGE_CONSTANT_PARAMETERS_H

#include "postgres.h"

#include "lib/stringinfo.h"
#include "nodes/params.h"
#include "nodes/parsenodes.h"
#include "nodes/pg_list.h"

#include "distributed/multi_physical_planner.h"


extern bool EnableParametersForLargeConstants;

extern void SetLargeConstants(Job *job);
extern bool DeparseQueryWithParameters(Query *query, List *largeConstantList,
									   StringInfo queryString);
extern ParamListInfo ParamListInfoForTasks(Job *job, ParamListInfo boundParams);
extern ParamListInfo ParamListInfoForLocalTasks(Job *job, ParamListInfo boundParams);
extern void ExtractLargeConstantsForRemoteExecution(Job *job, Oid **parameterTypes,
													const char ***parameterValues);

#endif /* LARGE_CONSTANT_PARAMETERS_H */
