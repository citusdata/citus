/*-------------------------------------------------------------------------
 *
 * large_constant_parameters.c
 *	  Sending large constants to shards as query parameters.
 *
 * For a query on many shards, the physical planner deparses the job query
 * once per shard. A constant becomes part of the query string each time the
 * query mentions it. That is expensive if the constant is large. Take a
 * nearest neighbor search:
 *
 *   SELECT id FROM items ORDER BY embedding <=> '[0.1, 0.2, ...]' LIMIT 10;
 *
 * The query on a shard mentions the vector twice, in the target list and in
 * the ORDER BY clause. With 1536 dimensions and 32 shards, the coordinator
 * writes more than 1 MB of text per search, which the workers have to parse.
 *
 * Therefore, the query strings of the tasks refer to large constants as
 * parameters $1, $2, and so on. The job has the values, which the executor
 * sends along with the query string of each task. The workers use the values to
 * plan the query, so they find the same plan as for a query that contains the
 * constants.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/detoast.h"
#include "access/transam.h"
#include "catalog/pg_type.h"
#include "nodes/bitmapset.h"
#include "nodes/nodeFuncs.h"
#include "nodes/value.h"
#include "utils/lsyscache.h"
#include "utils/plancache.h"

#include "distributed/citus_nodefuncs.h"
#include "distributed/citus_ruleutils.h"
#include "distributed/distributed_planner.h"
#include "distributed/large_constant_parameters.h"
#include "distributed/listutils.h"
#include "distributed/namespace_utils.h"


/*
 * We send constants as parameters if their value has at least this size in
 * bytes. Smaller constants are cheap to deparse and to parse, and it is easier
 * to read the queries of shards in logs if they contain them.
 */
#define LARGE_CONSTANT_SIZE 1024

/*
 * We do not use parameters for queries with more large constants than this,
 * because we compare all of them with each other to find equal ones.
 */
#define MAX_LARGE_CONSTANT_COUNT 100


/* controlled via a GUC */
bool EnableParametersForLargeConstants = true;


static List * FindLargeConstants(Job *job);
static bool FindLargeConstantsWalker(Node *node, List **largeConstantList);
static bool IsLargeConstant(Node *node);
static bool RequiresLargeLiteral(Node *node);
static Node * ReplaceLargeConstantsMutator(Node *node, List *largeConstantList);
static int ParameterIdForConstant(Const *constant, List *largeConstantList);
static bool MentionsAllParameters(const char *queryString, int parameterCount);


/*
 * SetLargeConstants stores the constants of the job query to which the query
 * strings of the tasks should refer as parameters in the job.
 *
 * We convert them to text right away, like the deparser does it for all other
 * constants. The text can depend on settings such as DateStyle, which might
 * have changed when a prepared statement is executed.
 */
void
SetLargeConstants(Job *job)
{
	job->largeConstantList = FindLargeConstants(job);
	job->largeConstantTextList = NIL;

	if (job->largeConstantList == NIL)
	{
		return;
	}

	/* get names with a schema, for example in a constant of type regclass[] */
	int saveNestLevel = PushEmptySearchPath();

	Const *constant = NULL;
	foreach_declared_ptr(constant, job->largeConstantList)
	{
		Oid outputFunctionId = InvalidOid;
		bool typeIsVarlena = false;
		getTypeOutputInfo(constant->consttype, &outputFunctionId, &typeIsVarlena);

		char *constantText = OidOutputFunctionCall(outputFunctionId,
												   constant->constvalue);
		job->largeConstantTextList = lappend(job->largeConstantTextList,
											 makeString(constantText));
	}

	PopEmptySearchPath(saveNestLevel);
}


/*
 * FindLargeConstants returns the constants of the job query to which the query
 * strings of the tasks should refer as parameters. Equal constants are only
 * once in the list. The first one is the value of $1, the second one the value
 * of $2, and so on.
 */
static List *
FindLargeConstants(Job *job)
{
	List *largeConstantList = NIL;

	if (!EnableParametersForLargeConstants)
	{
		return NIL;
	}

	/*
	 * This setting makes the planner ignore the values of parameters. If it is
	 * set for the database or the user, it also applies to the workers.
	 */
	if (plan_cache_mode == PLAN_CACHE_MODE_FORCE_GENERIC_PLAN)
	{
		return NIL;
	}

	/*
	 * The query strings of a MapMergeJob become part of other queries, which do
	 * not have our parameters.
	 */
	if (CitusIsA(job, MapMergeJob))
	{
		return NIL;
	}

	bool keepConstants = FindLargeConstantsWalker((Node *) job->jobQuery,
												  &largeConstantList);
	if (keepConstants)
	{
		return NIL;
	}

	/*
	 * Our parameters would have the same numbers as those of the query, but
	 * the planner usually has replaced the latter by constants at this point.
	 */
	if (largeConstantList != NIL &&
		HasUnresolvedExternParamsWalker((Node *) job->jobQuery, NULL))
	{
		return NIL;
	}

	return largeConstantList;
}


/*
 * FindLargeConstantsWalker adds the large constants in the given expression or
 * query to the list. It returns true if we should not use parameters, because
 * there are too many constants, or because one of them has to be a literal.
 *
 * We do not use parameters for the remaining constants in the latter case.
 * Equal expressions have to stay equal, for example the ones in the target list
 * and in GROUP BY, so we have to replace a constant everywhere or nowhere.
 */
static bool
FindLargeConstantsWalker(Node *node, List **largeConstantList)
{
	if (node == NULL)
	{
		return false;
	}

	if (RequiresLargeLiteral(node))
	{
		return true;
	}

	if (IsLargeConstant(node))
	{
		if (ParameterIdForConstant((Const *) node, *largeConstantList) == 0)
		{
			*largeConstantList = lappend(*largeConstantList, node);
		}

		return list_length(*largeConstantList) > MAX_LARGE_CONSTANT_COUNT;
	}

	if (IsA(node, Query))
	{
		Query *query = (Query *) node;
		if (query_tree_walker(query, FindLargeConstantsWalker, largeConstantList,
							  QTW_IGNORE_RANGE_TABLE))
		{
			return true;
		}

		RangeTblEntry *rangeTableEntry = NULL;
		foreach_declared_ptr(rangeTableEntry, query->rtable)
		{
			/* shards have their own policies, so we do not send their conditions */
			RangeTblEntry entryWithoutPolicies = *rangeTableEntry;
			entryWithoutPolicies.securityQuals = NIL;

			if (range_table_entry_walker(&entryWithoutPolicies, FindLargeConstantsWalker,
										 largeConstantList, 0))
			{
				return true;
			}
		}

		return false;
	}

	return expression_tree_walker(node, FindLargeConstantsWalker, largeConstantList);
}


/*
 * IsLargeConstant returns whether the given node is a constant that is large
 * enough to be sent as a parameter, and for which a parameter has the same
 * meaning on the worker.
 */
static bool
IsLargeConstant(Node *node)
{
	if (!IsA(node, Const))
	{
		return false;
	}

	Const *constant = (Const *) node;

	/* only values with a variable length can be large */
	if (constant->constisnull || constant->constlen != -1 ||
		toast_raw_datum_size(constant->constvalue) < LARGE_CONSTANT_SIZE)
	{
		return false;
	}

	/* a parameter always has the default collation of its type */
	if (constant->constcollid != get_typcollation(constant->consttype))
	{
		return false;
	}

	/* the deparser only adds a type modifier to parameters of user-defined types */
	if (constant->consttypmod != -1 && constant->consttype < FirstNormalObjectId)
	{
		return false;
	}

	/* the paths of the columns of JSON_TABLE have to be literals */
	if (constant->consttype == JSONPATHOID)
	{
		return false;
	}

	/* parameters cannot have a pseudo-type, such as record */
	return get_typtype(constant->consttype) != TYPTYPE_PSEUDO;
}


/*
 * RequiresLargeLiteral returns whether the given expression has a large constant
 * that has to be a literal in the query string.
 */
static bool
RequiresLargeLiteral(Node *node)
{
	if (IsA(node, FuncExpr) && ((FuncExpr *) node)->funcformat == COERCE_SQL_SYNTAX)
	{
		/* the deparser needs the constant in EXTRACT(field FROM source), for example */
		Node *argument = NULL;
		foreach_declared_ptr(argument, ((FuncExpr *) node)->args)
		{
			if (IsLargeConstant(argument))
			{
				return true;
			}
		}
	}
	else if (IsA(node, JsonBehavior))
	{
		/* DEFAULT ... ON EMPTY and DEFAULT ... ON ERROR do not allow parameters */
		List *largeConstantList = NIL;

		return FindLargeConstantsWalker(((JsonBehavior *) node)->expr,
										&largeConstantList) ||
			   largeConstantList != NIL;
	}

	return false;
}


/*
 * DeparseQueryWithParameters deparses the query of a task into queryString,
 * which refers to the given large constants as parameters.
 *
 * The function returns false if queryString contains the constants instead,
 * and hence needs to be executed without parameters.
 */
bool
DeparseQueryWithParameters(Query *query, List *largeConstantList, StringInfo queryString)
{
	if (largeConstantList != NIL)
	{
		Query *queryWithParameters =
			(Query *) ReplaceLargeConstantsMutator((Node *) query, largeConstantList);

		pg_get_query_def(queryWithParameters, queryString);

		if (MentionsAllParameters(queryString->data, list_length(largeConstantList)))
		{
			return true;
		}

		resetStringInfo(queryString);
	}

	pg_get_query_def(query, queryString);

	return false;
}


/*
 * ReplaceLargeConstantsMutator returns a copy of the given expression or query
 * in which parameters replace the constants that are in the list.
 */
static Node *
ReplaceLargeConstantsMutator(Node *node, List *largeConstantList)
{
	if (node == NULL)
	{
		return NULL;
	}

	if (IsLargeConstant(node))
	{
		Const *constant = (Const *) node;
		int parameterId = ParameterIdForConstant(constant, largeConstantList);

		if (parameterId > 0)
		{
			Param *parameter = makeNode(Param);
			parameter->paramkind = PARAM_EXTERN;
			parameter->paramid = parameterId;
			parameter->paramtype = constant->consttype;
			parameter->paramtypmod = constant->consttypmod;
			parameter->paramcollid = constant->constcollid;
			parameter->location = -1;

			return (Node *) parameter;
		}
	}

	if (IsA(node, Query))
	{
		return (Node *) query_tree_mutator((Query *) node, ReplaceLargeConstantsMutator,
										   largeConstantList, 0);
	}

	return expression_tree_mutator(node, ReplaceLargeConstantsMutator,
								   largeConstantList);
}


/*
 * ParameterIdForConstant returns the number of the parameter whose value is
 * equal to the given constant, or 0 if there is none.
 */
static int
ParameterIdForConstant(Const *constant, List *largeConstantList)
{
	int parameterId = 1;

	Const *largeConstant = NULL;
	foreach_declared_ptr(largeConstant, largeConstantList)
	{
		if (equal(largeConstant, constant))
		{
			return parameterId;
		}

		parameterId++;
	}

	return 0;
}


/*
 * MentionsAllParameters returns whether the given query string refers to each
 * of the parameters $1 to $parameterCount.
 *
 * Workers derive the types of user-defined parameters from the query string,
 * so they reject a query that does not mention all of them. A task can lack a
 * constant, since we remove the arms of an OR clause that do not match any row
 * of its shard. We check the query string and not the query tree, because the
 * deparser can skip parts of the tree.
 */
static bool
MentionsAllParameters(const char *queryString, int parameterCount)
{
	Bitmapset *parameterIds = NULL;
	char quote = '\0';

	for (const char *position = queryString; *position != '\0'; position++)
	{
		if (quote != '\0')
		{
			/* the deparser doubles quotes in literals and quoted identifiers */
			if (*position == quote)
			{
				quote = '\0';
			}
		}
		else if (*position == '\'' || *position == '"')
		{
			quote = *position;
		}
		else if (*position == '$')
		{
			parameterIds = bms_add_member(parameterIds, strtoul(position + 1, NULL, 10));
		}
	}

	return bms_num_members(parameterIds) == parameterCount;
}


/*
 * ParamListInfoForTasks returns the parameters for the query strings of the
 * tasks of the given job. These are its large constants, if there are any. We
 * do not need boundParams, the parameters of the distributed query, in that
 * case. The planner replaced them by constants before.
 */
ParamListInfo
ParamListInfoForTasks(Job *job, ParamListInfo boundParams)
{
	if (job->largeConstantList == NIL)
	{
		return boundParams;
	}

	ParamListInfo paramListInfo = makeParamList(list_length(job->largeConstantList));
	int parameterIndex = 0;

	Const *constant = NULL;
	foreach_declared_ptr(constant, job->largeConstantList)
	{
		ParamExternData *parameter = &paramListInfo->params[parameterIndex];
		parameter->value = constant->constvalue;
		parameter->isnull = false;
		parameter->pflags = PARAM_FLAG_CONST;
		parameter->ptype = constant->consttype;

		parameterIndex++;
	}

	return paramListInfo;
}


/*
 * ParamListInfoForLocalTasks is like ParamListInfoForTasks(), but returns the
 * parameters for tasks that we execute on this node.
 *
 * We read the values of large constants from the text that other nodes get. The
 * text can be a rounded floating-point number, for example, and a query should
 * use the same value for all shards.
 */
ParamListInfo
ParamListInfoForLocalTasks(Job *job, ParamListInfo boundParams)
{
	ParamListInfo paramListInfo = ParamListInfoForTasks(job, boundParams);
	int parameterIndex = 0;

	String *constantText = NULL;
	foreach_declared_ptr(constantText, job->largeConstantTextList)
	{
		ParamExternData *parameter = &paramListInfo->params[parameterIndex];
		Oid inputFunctionId = InvalidOid;
		Oid typeIoParam = InvalidOid;
		getTypeInputInfo(parameter->ptype, &inputFunctionId, &typeIoParam);

		parameter->value = OidInputFunctionCall(inputFunctionId, strVal(constantText),
												typeIoParam, -1);
		parameterIndex++;
	}

	return paramListInfo;
}


/*
 * ExtractLargeConstantsForRemoteExecution fills the arrays with the types and
 * values of the parameters for the query strings of the tasks of the given job,
 * see ExtractParametersForRemoteExecution(). The job must have large constants.
 */
void
ExtractLargeConstantsForRemoteExecution(Job *job, Oid **parameterTypes,
										const char ***parameterValues)
{
	int parameterCount = list_length(job->largeConstantList);
	int parameterIndex = 0;

	*parameterTypes = (Oid *) palloc0(parameterCount * sizeof(Oid));
	*parameterValues = (const char **) palloc0(parameterCount * sizeof(char *));

	Const *constant = NULL;
	String *constantText = NULL;
	forboth_ptr(constant, job->largeConstantList, constantText,
				job->largeConstantTextList)
	{
		/* user-defined types have another OID on other nodes, let them infer it */
		if (constant->consttype < FirstNormalObjectId)
		{
			(*parameterTypes)[parameterIndex] = constant->consttype;
		}

		(*parameterValues)[parameterIndex] = strVal(constantText);

		parameterIndex++;
	}
}
