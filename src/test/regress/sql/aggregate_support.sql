--
-- AGGREGATE SUPPORT
--
-- Tests support for user defined aggregates

create schema aggregate_support;
set search_path to aggregate_support;
set citus.coordinator_aggregation_strategy to 'disabled';

-- We test with & without STRICT as our code is responsible for managing these NULL checks
create function sum2_sfunc_strict(state int, x int)
returns int immutable strict language plpgsql as $$
begin return state + x;
end;
$$;

create function sum2_finalfunc_strict(state int)
returns int immutable strict language plpgsql as $$
begin return state * 2;
end;
$$;

create function sum2_sfunc(state int, x int)
returns int immutable language plpgsql as $$
begin return state + x;
end;
$$;

create function sum2_finalfunc(state int)
returns int immutable language plpgsql as $$
begin return state * 2;
end;
$$;

create aggregate sum2 (int) (
    sfunc = sum2_sfunc,
    stype = int,
    finalfunc = sum2_finalfunc,
    combinefunc = sum2_sfunc,
    initcond = '0'
);

create aggregate sum2_strict (int) (
    sfunc = sum2_sfunc_strict,
    stype = int,
    finalfunc = sum2_finalfunc_strict,
    combinefunc = sum2_sfunc_strict
);

select create_distributed_function('sum2(int)');
select create_distributed_function('sum2_strict(int)');

-- user-defined aggregates with multiple-parameters
create function psum_sfunc(s int, x int, y int)
returns int immutable language plpgsql as $$
begin return coalesce(s,0) + coalesce(x*y+3,1);
end;
$$;

create  function psum_sfunc_strict(s int, x int, y int)
returns int immutable strict language plpgsql as $$
begin return coalesce(s,0) + coalesce(x*y+3,1);
end;
$$;

create function psum_combinefunc(s1 int, s2 int)
returns int immutable language plpgsql as $$
begin return coalesce(s1,0) + coalesce(s2,0);
end;
$$;

create function psum_combinefunc_strict(s1 int, s2 int)
returns int immutable strict language plpgsql as $$
begin return coalesce(s1,0) + coalesce(s2,0);
end;
$$;

create function psum_finalfunc(x int)
returns int immutable language plpgsql as $$
begin return x * 2;
end;
$$;

create function psum_finalfunc_strict(x int)
returns int immutable strict language plpgsql as $$
begin return x * 2;
end;
$$;

create aggregate psum(int, int)(
    sfunc=psum_sfunc,
    combinefunc=psum_combinefunc,
    finalfunc=psum_finalfunc,
    stype=int
);

create aggregate psum_strict(int, int)(
    sfunc=psum_sfunc_strict,
    combinefunc=psum_combinefunc_strict,
    finalfunc=psum_finalfunc_strict,
    stype=int,
    initcond=0
);

select create_distributed_function('psum(int,int)');
select create_distributed_function('psum_strict(int,int)');

-- generate test data
SET citus.next_shard_id TO 83674000;
create table aggdata (id int, key int, val int, valf float8);
select create_distributed_table('aggdata', 'id');
insert into aggdata (id, key, val, valf) values (1, 1, 2, 11.2), (2, 1, NULL, 2.1), (3, 2, 2, 3.22), (4, 2, 3, 4.23), (5, 2, 5, 5.25), (6, 3, 4, 63.4), (7, 5, NULL, 75), (8, 6, NULL, NULL), (9, 6, NULL, 96), (10, 7, 8, 1078), (11, 9, 0, 1.19);

select key, sum2(val), sum2_strict(val), stddev(valf)::numeric(10,5), psum(val, valf::int), psum_strict(val, valf::int) from aggdata group by key order by key;
-- FILTER supported
select key, sum2(val) filter (where valf < 5), sum2_strict(val) filter (where valf < 5) from aggdata group by key order by key;
-- DISTINCT unsupported, unless grouped by partition key
select key, sum2(distinct val), sum2_strict(distinct val), psum(distinct val, valf::int), psum_strict(distinct val, valf::int) from aggdata group by key order by key;
select id, sum2(distinct val), sum2_strict(distinct val), psum(distinct val, valf::int), psum_strict(distinct val, valf::int) from aggdata group by id order by id;
-- ORDER BY unsupported
select key, sum2(val order by valf), sum2_strict(val order by valf), psum(val, valf::int order by valf), psum_strict(val, valf::int order by valf) from aggdata group by key order by key;
-- Test handling a lack of intermediate results
select sum2(val), sum2_strict(val), psum(val, valf::int), psum_strict(val, valf::int) from aggdata where valf = 0;
-- Test HAVING
select key, stddev(valf)::numeric(10,5) from aggdata group by key having stddev(valf) > 2 order by key;
select key, stddev(valf)::numeric(10,5) from aggdata group by key having stddev(val::float8) > 1 order by key;
select key, corr(valf,valf+val)::numeric(10,5) from aggdata group by key having corr(valf,valf+val) < 1 order by key;
select key, corr(valf,valf+val)::numeric(10,5) from aggdata group by key having corr(valf::float8,valf+val) < 1 order by key;
-- Previously aggregated on master, pushed down to workers with multi-parameter support
select floor(val/2), corr(valf, valf + val)::numeric(10,5) from aggdata group by floor(val/2) order by 1;
select floor(val/2), corr(valf, valf + val)::numeric(10,5) from aggdata group by floor(val/2) having corr(valf + val, val) < 1 order by 1;

-- built-in binary aggregates for statistics
select regr_count(valf,val)::numeric(10,5)from aggdata;
select regr_sxx(valf,val)::numeric(10,5) from aggdata;
select regr_syy(valf,val)::numeric(10,3) from aggdata;
select regr_sxy(valf,val)::numeric(10,5) from aggdata;
select regr_avgx(valf,val)::numeric(10,5), regr_avgy(valf,val)::numeric(10,5) from aggdata;
select regr_r2(valf,val)::numeric(10,5) from aggdata;
select regr_slope(valf,val)::numeric(10,5), regr_intercept(valf,val)::numeric(10,5) from aggdata;
select covar_pop(valf,val)::numeric(10,5), covar_samp(valf,val)::numeric(10,5) from aggdata;

-- explain works on a distributed table
set citus.explain_analyze_sort_method to 'taskId';
EXPLAIN (ANALYZE ON, COSTS OFF, SUMMARY OFF, TIMING OFF, BUFFERS OFF) SELECT key, sum2_strict(val) from aggdata group by key order by key;


-- aggregates with internal stype works.
CREATE AGGREGATE internalsum(int8) (
    sfunc = int8_avg_accum,
    stype = internal,
    finalfunc = numeric_poly_sum,
    combinefunc = int8_avg_combine,
    serialfunc = int8_avg_serialize,
    deserialfunc = int8_avg_deserialize
);

CREATE AGGREGATE internalsum_noserial(int8) (
    sfunc = int8_avg_accum,
    stype = internal,
    finalfunc = numeric_poly_sum,
    combinefunc = int8_avg_combine
);

SELECT key, internalsum(val), sum(val) from aggdata group by key order by key;

-- see that the explain is pushed to the shards.
EXPLAIN (ANALYZE ON, COSTS OFF, SUMMARY OFF, TIMING OFF, BUFFERS OFF) SELECT key, internalsum(val) from aggdata group by key order by key;

-- without a serialfunc always fails.
SELECT key, internalsum_noserial(val), sum(val) from aggdata group by key order by key;

-- but this works if we allow coordinator combine
set citus.coordinator_aggregation_strategy to 'row-gather';
SELECT key, internalsum_noserial(val), sum(val) from aggdata group by key order by key;
set citus.coordinator_aggregation_strategy to 'disabled';

-- if the GUC is unset, do not allow pushdown.
set citus.allow_aggregate_worker_combine_on_internal_types to off;
SELECT key, internalsum(val), sum(val) from aggdata group by key order by key;
reset citus.allow_aggregate_worker_combine_on_internal_types;

DROP AGGREGATE internalsum(int8);
DROP AGGREGATE internalsum_noserial(int8);

-- binary string aggregation
create function binstragg_sfunc(s text, e1 text, e2 text)
returns text immutable language plpgsql as $$
begin case when coalesce(e1,'') > coalesce(s,'') and coalesce(e1,'') > coalesce(e2,'') then return e1;
           when coalesce(e2,'') > coalesce(s,'') and coalesce(e2,'') > coalesce(e1,'') then return e2;
           else return s;
      end case;
end;
$$;

create function binstragg_combinefunc(s1 text, s2 text)
returns text immutable language plpgsql as $$
begin if coalesce(s1,'') > coalesce(s2,'') then return s1; else return s2; end if;
end;
$$;

create aggregate binstragg(text, text)(
    sfunc=binstragg_sfunc,
    combinefunc=binstragg_combinefunc,
    stype=text
);
-- verify that the aggregate is added into pg_dist_object, on each worker
SELECT run_command_on_workers($$SELECT count(*) from pg_catalog.pg_dist_object where objid = 'aggregate_support.binstragg'::regproc;$$);

SELECT run_command_on_workers($$select count(*) from pg_aggregate where aggfnoid::text like '%binstragg%';$$);

select create_distributed_function('binstragg(text,text)');

create table txttbl(id int, col1 text, col2 text);

select create_distributed_table('txttbl', 'id');

insert into txttbl values (1, 'aaaa', 'bbbb'), (2, 'cccc', 'dddd'), (3, 'eeee', 'ffff'), (4, 'gggg', 'hhhh'), (5, 'iiii', 'jjjj'), (6, 'kkkk', 'llll'), (7, 'mmmm', 'nnnn'), (8, 'oooo', 'pppp'), (9, 'qqqq', 'rrrr'), (10, 'ssss', 'tttt'), (11, 'uuuu', 'vvvv'), (12, 'wwww', 'xxxx'), (13, 'yyyy', 'zzzz');

select binstragg(col1, col2) from txttbl;

create table users_table (user_id int, time timestamp, value_1 int, value_2 int, value_3 float, value_4 bigint);
select create_distributed_table('users_table', 'user_id');

create table events_table (user_id int, time timestamp, event_type int, value_2 int, value_3 float, value_4 bigint);
select create_distributed_table('events_table', 'user_id');


insert into users_table select i % 10000, timestamp '2014-01-10 20:00:00' +
       i * (timestamp '2014-01-20 20:00:00' -
                   timestamp '2014-01-10 10:00:00'),i, i % 100, i % 5 from generate_series(0, 1000) i;


insert into events_table select i % 10000, timestamp '2014-01-10 20:00:00' +
       i * (timestamp '2014-01-20 20:00:00' -
                   timestamp '2014-01-10 10:00:00'),i, i % 100, i % 5 from generate_series(0, 10000) i;

-- query with window functions, the agg. inside the window functions
select value_3, to_char(date_trunc('day', time), 'YYYYMMDD') as time, rank() over my_win as my_rank
from events_table
group by
    value_3, date_trunc('day', time)
    WINDOW my_win as (partition by regr_syy(event_type%10, value_2)::int order by count(*) desc)
order by 1,2,3
limit 5;

-- query with window functions, the agg. outside the window functions
select regr_syy(event_type%10, value_2)::int, value_3, to_char(date_trunc('day', time), 'YYYYMMDD') as time, rank() over my_win as my_rank
from events_table
group by
    value_3, date_trunc('day', time)
    WINDOW my_win as (partition by value_3 order by count(*) desc)
order by 1,2,3
limit 5;

-- query with only order by
select regr_syy(event_type%10, value_2)::int
from events_table
order by 1 desc;

-- query with group by + target list + order by
select count(*), regr_syy(event_type%10, value_2)::int
from events_table
group by value_3
order by 2 desc;

-- query with group by + order by
select count(*)
from events_table
group by value_3
order by regr_syy(event_type%10, value_2)::int desc;

-- query with basic join
select regr_syy(u1.user_id, u2.user_id)::int
from users_table  u1, events_table u2
where u1.user_id = u2.user_id;

-- agg. with filter with columns
select regr_syy(u1.user_id, u2.user_id) filter (where u1.value_1 < 5)::numeric(10,3)
from users_table  u1, events_table u2
where u1.user_id = u2.user_id;

-- agg with filter and group by
select regr_syy(u1.user_id, u2.user_id) filter (where (u1.value_1) < 5)::numeric(10,3)
from users_table  u1, events_table u2
where u1.user_id = u2.user_id
group by u1.value_3;

-- agg. with filter with consts
select regr_syy(u1.user_id, u2.user_id) filter (where '0300030' LIKE '%3%')::int
from users_table  u1, events_table u2
where u1.user_id = u2.user_id;

-- multiple aggs with filters
select regr_syy(u1.user_id, u2.user_id) filter (where u1.value_1 < 5)::numeric(10,3), regr_syy(u1.value_1, u2.value_2) filter (where u1.user_id < 5)::numeric(10,3)
from users_table  u1, events_table u2
where u1.user_id = u2.user_id;

-- query with where false
select regr_syy(u1.user_id, u2.user_id) filter (where u1.value_1 < 5)::numeric(10,3), regr_syy(u1.value_1, u2.value_2) filter (where u1.user_id < 5)::numeric(10,3)
from users_table  u1, events_table u2
where 1=0;

-- a CTE forced to be planned recursively (via OFFSET 0)
with cte_1 as
(
    select
        regr_syy(u1.user_id, u2.user_id) filter (where u1.value_1 < 5)::numeric(10,3), regr_syy(u1.value_1, u2.value_2) filter (where u1.user_id < 5)::numeric(10,3)
    from users_table  u1, events_table u2
    where u1.user_id = u2.user_id
    OFFSET 0
)
select
*
from
cte_1;

-- Test https://github.com/citusdata/citus/issues/3446
set citus.coordinator_aggregation_strategy to 'row-gather';
select id, stddev(val) from aggdata group by id order by 1;
set citus.coordinator_aggregation_strategy to 'disabled';

-- test polymorphic aggregates from https://github.com/citusdata/citus/issues/2397
-- we do not currently support pseudotypes for transition types, so this errors for now
CREATE OR REPLACE FUNCTION first_agg(anyelement, anyelement)
RETURNS anyelement AS $$
	SELECT CASE WHEN $1 IS NULL THEN $2 ELSE $1 END;
$$ LANGUAGE SQL STABLE;

CREATE AGGREGATE first (
	sfunc    = first_agg,
	basetype = anyelement,
	stype    = anyelement,
	combinefunc = first_agg
);

CREATE OR REPLACE FUNCTION last_agg(anyelement, anyelement)
RETURNS anyelement AS $$
	SELECT $2;
$$ LANGUAGE SQL STABLE;

CREATE AGGREGATE last (
	sfunc    = last_agg,
	basetype = anyelement,
	stype    = anyelement,
	combinefunc = last_agg
);

SELECT create_distributed_function('first(anyelement)');
SELECT create_distributed_function('last(anyelement)');

SELECT key, first(val ORDER BY id), last(val ORDER BY id)
FROM aggdata GROUP BY key ORDER BY key;

-- However, GROUP BY on distribution column gets pushed down
SELECT id, first(val ORDER BY key), last(val ORDER BY key)
FROM aggdata GROUP BY id ORDER BY id;

-- Test that expressions don't slip past. This fails
SELECT id%5, first(val ORDER BY key), last(val ORDER BY key)
FROM aggdata GROUP BY id%5 ORDER BY id%5;

-- test aggregate with stype which is not a by-value datum
create function sumstring_sfunc(state text, x text)
returns text immutable language plpgsql as $$
begin return (state::float8 + x::float8)::text;
end;
$$;

create aggregate sumstring(text) (
	sfunc = sumstring_sfunc,
	stype = text,
	combinefunc = sumstring_sfunc,
	initcond = '0'
);
-- verify that the aggregate is propagated
select aggfnoid from pg_aggregate where aggfnoid::text like '%sumstring%';
SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%sumstring%';$$);

select create_distributed_function('sumstring(text)');
select sumstring(valf::text) from aggdata where valf is not null;

-- test aggregate with stype that has an expanded read-write form
CREATE FUNCTION array_sort (int[])
RETURNS int[] LANGUAGE SQL AS $$
    SELECT ARRAY(SELECT unnest($1) ORDER BY 1)
$$;

create aggregate array_collect_sort(el int) (
	sfunc = array_append,
	stype = int[],
	combinefunc = array_cat,
	finalfunc = array_sort,
	initcond = '{}'
);
select create_distributed_function('array_collect_sort(int)');

select array_collect_sort(val) from aggdata;

-- Test multiuser scenario
create user notsuper;
grant all on schema aggregate_support to notsuper;
grant all on all tables in schema aggregate_support to notsuper;
select 1 from run_command_on_workers($$
grant all on schema aggregate_support to notsuper;
grant all on all tables in schema aggregate_support to notsuper;
$$);
set role notsuper;
select array_collect_sort(val) from aggdata;
reset role;
drop owned by notsuper;
drop user notsuper;

-- Test aggregation on coordinator
set citus.coordinator_aggregation_strategy to 'row-gather';

select key, first(val order by id), last(val order by id)
from aggdata group by key order by key;

select key, sum2(distinct val), sum2_strict(distinct val) from aggdata group by key order by key;
select key, sum2(val order by valf), sum2_strict(val order by valf) from aggdata group by key order by key;
select string_agg(distinct floor(val/2)::text, '|' order by floor(val/2)::text) from aggdata;
select string_agg(distinct floor(val/2)::text, '|' order by floor(val/2)::text) filter (where val < 5) from aggdata;
select mode() within group (order by floor(val/2)) from aggdata;
select percentile_cont(0.5) within group(order by valf) from aggdata;
select key, percentile_cont(key/10.0) within group(order by val) from aggdata group by key;
select array_agg(val order by valf) from aggdata;

-- test by using some other node types as arguments to agg
select key, percentile_cont((key - (key > 4)::int) / 10.0) within group(order by val) from aggdata group by key;

-- Test TransformSubqueryNode

select * FROM (
    SELECT key, mode() within group (order by floor(agg1.val/2)) m from aggdata agg1
    group by key
) subq ORDER BY 2, 1 LIMIT 5;

select * FROM (
    SELECT key k, avg(distinct floor(agg1.val/2)) m from aggdata agg1
    group by key
) subq
order by k,m;

-- Test TransformsSubqueryNode with group by not in FROM (failed in past)
select count(*) FROM (
    SELECT avg(distinct floor(agg1.val/2)) m from aggdata agg1
    group by key
) subq;


select key, count(distinct aggdata)
from aggdata group by key order by 1, 2;

-- GROUPING parses to GroupingFunc, distinct from Aggref
-- These three queries represent edge cases implementation would have to consider
-- For now we error out of all three
select grouping(id)
from aggdata group by id order by 1 limit 3;

select key, grouping(val)
from aggdata group by key, val order by 1, 2;

select key, grouping(val), sum(distinct valf)
from aggdata group by key, val order by 1, 2;


-- Test https://github.com/citusdata/citus/issues/3328
create table nulltable(id int);
insert into nulltable values (0);
-- These cases are not type correct
select pg_catalog.worker_partial_agg('string_agg(text,text)'::regprocedure, id) from nulltable;
select pg_catalog.worker_partial_agg('sum(int8)'::regprocedure, id) from nulltable;
select pg_catalog.coord_combine_agg('sum(float8)'::regprocedure, id::text::cstring, null::text) from nulltable;
select pg_catalog.coord_combine_agg('avg(float8)'::regprocedure, ARRAY[id,id,id]::text::cstring, null::text) from nulltable;
-- These cases are type correct
select pg_catalog.worker_partial_agg('sum(int)'::regprocedure, id) from nulltable;
select pg_catalog.coord_combine_agg('sum(float8)'::regprocedure, id::text::cstring, null::float8) from nulltable;
select pg_catalog.coord_combine_agg('avg(float8)'::regprocedure, ARRAY[id,id,id]::text::cstring, null::float8) from nulltable;


-- Test that we don't crash with empty resultset
-- See https://github.com/citusdata/citus/issues/3953
CREATE TABLE t1 (a int PRIMARY KEY, b int);
CREATE TABLE t2 (a int PRIMARY KEY, b int);
SELECT create_distributed_table('t1','a');
SELECT 'foo' as foo, count(distinct b) FROM t1;
SELECT 'foo' as foo, count(distinct b) FROM t2;
SELECT 'foo' as foo, string_agg(distinct a::character varying, ',') FROM t1;
SELECT 'foo' as foo, string_agg(distinct a::character varying, ',') FROM t2;


CREATE OR REPLACE FUNCTION const_function(int)
RETURNS int STABLE
LANGUAGE plpgsql
AS $function$
BEGIN
RAISE NOTICE 'stable_fn called';
RETURN 1;
END;
$function$;

CREATE OR REPLACE FUNCTION square_func_stable(int)
RETURNS int STABLE
LANGUAGE plpgsql
AS $function$
BEGIN
RETURN $1 * $1;
END;
$function$;

SET citus.enable_metadata_sync TO OFF;
CREATE OR REPLACE FUNCTION square_func(int)
RETURNS int
LANGUAGE plpgsql
AS $function$
BEGIN
RETURN $1 * $1;
END;
$function$;
RESET citus.enable_metadata_sync;

SELECT const_function(1), string_agg(a::character, ',') FROM t1;
SELECT const_function(1), count(b) FROM t1;
SELECT const_function(1), count(b), 10 FROM t1;
SELECT const_function(1), count(b), const_function(10) FROM t1;
SELECT square_func(5), string_agg(a::character, ','),const_function(1) FROM t1;
SELECT square_func_stable(5), string_agg(a::character, ','),const_function(1) FROM t1;

-- this will error since the expression will be
-- pushed down (group by) and the function doesn't exist on workers
SELECT square_func(5), a FROM t1 GROUP BY a;
-- this will error since it has group by even though there is an aggregation
-- the expression will be pushed down.
SELECT square_func(5), a, count(a) FROM t1 GROUP BY a;

-- Test the cases where the worker agg exec. returns no tuples.

CREATE TABLE dist_table (dist_col int, agg_col numeric);
SELECT create_distributed_table('dist_table', 'dist_col');

CREATE TABLE ref_table (int_col int);
SELECT create_reference_table('ref_table');

SELECT PERCENTILE_DISC(.25) WITHIN GROUP (ORDER BY agg_col)
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT PERCENTILE_DISC(.25) WITHIN GROUP (ORDER BY agg_col)
FROM (SELECT *, random() FROM dist_table) a;

SELECT PERCENTILE_DISC((2 > random())::int::numeric / 10) WITHIN GROUP (ORDER BY agg_col)
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT SUM(COALESCE(agg_col, 3))
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT AVG(COALESCE(agg_col, 10))
FROM dist_table
LEFT JOIN ref_table ON TRUE;

insert into dist_table values (2, 11.2), (3, NULL), (6, 3.22), (3, 4.23), (5, 5.25), (4, 63.4), (75, NULL), (80, NULL), (96, NULL), (8, 1078), (0, 1.19);

-- run the same queries after loading some data
SELECT PERCENTILE_DISC(.25) WITHIN GROUP (ORDER BY agg_col)
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT PERCENTILE_DISC(.25) WITHIN GROUP (ORDER BY agg_col)
FROM (SELECT *, random() FROM dist_table) a;

SELECT PERCENTILE_DISC((2 > random())::int::numeric / 10) WITHIN GROUP (ORDER BY agg_col)
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT floor(SUM(COALESCE(agg_col, 3)))
FROM dist_table
LEFT JOIN ref_table ON TRUE;

SELECT floor(AVG(COALESCE(agg_col, 10)))
FROM dist_table
LEFT JOIN ref_table ON TRUE;

-- try createing aggregate having non-distributable dependency type
create table dummy_tbl (a int);
create function dummy_fnc(a dummy_tbl, d double precision) RETURNS dummy_tbl
    AS $$SELECT 1;$$ LANGUAGE sql;
-- should give warning and create aggregate local only
create aggregate dependent_agg (float8) (stype=dummy_tbl, sfunc=dummy_fnc);

-- clear and try again with distributed table
DROP TABLE dummy_tbl CASCADE;

create table dummy_tbl (a int);
SELECT create_distributed_table('dummy_tbl','a');
create function dummy_fnc(a dummy_tbl, d double precision) RETURNS dummy_tbl
    AS $$SELECT 1;$$ LANGUAGE sql;

-- test in tx block
-- shouldn't distribute, as citus.create_object_propagation is set to deferred
BEGIN;
SET LOCAL citus.create_object_propagation TO deferred;
create aggregate dependent_agg (float8) (stype=dummy_tbl, sfunc=dummy_fnc);
COMMIT;
-- verify not distributed
SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%dependent_agg%';$$);

drop aggregate dependent_agg ( double precision);

-- now try with create_object_propagation = immediate
SET citus.create_object_propagation TO immediate;
-- should distribute, as citus.create_object_propagation is set to immediate
-- will switch to sequential mode
BEGIN;
create aggregate dependent_agg (float8) (stype=dummy_tbl, sfunc=dummy_fnc);
COMMIT;

-- verify distributed
SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%dependent_agg%';$$);

drop aggregate dependent_agg ( double precision);

-- now try with create_object_propagation = automatic
SET citus.create_object_propagation TO automatic;
-- should distribute, as citus.create_object_propagation is set to automatic
-- will switch to sequential mode
BEGIN;
create aggregate dependent_agg (float8) (stype=dummy_tbl, sfunc=dummy_fnc);
COMMIT;

-- verify distributed
SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%dependent_agg%';$$);

-- verify that the aggregate is added into pg_dist_object, on each worker
SELECT run_command_on_workers($$SELECT count(*) from pg_catalog.pg_dist_object where objid = 'aggregate_support.dependent_agg'::regproc;$$);

RESET citus.create_object_propagation;

-- drop and test outside of tx block
drop aggregate dependent_agg (float8);
-- verify that the aggregate is removed from pg_dist_object, on each worker
SELECT run_command_on_workers($$SELECT count(*) from pg_catalog.pg_dist_object where objid = 'aggregate_support.dependent_agg'::regproc;$$);
create aggregate dependent_agg (float8) (stype=dummy_tbl, sfunc=dummy_fnc);
--verify
SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%dependent_agg%';$$);

DROP TABLE dummy_tbl CASCADE;

-- Show that polymorphic aggregates with zero-argument works
CREATE FUNCTION stfnp_zero_arg(int[]) RETURNS int[] AS
'select $1' LANGUAGE SQL;

CREATE FUNCTION ffp_zero_arg(anyarray) RETURNS anyarray AS
'select $1' LANGUAGE SQL;

CREATE AGGREGATE zero_arg_agg(*) (SFUNC = stfnp_zero_arg, STYPE = int4[],
  FINALFUNC = ffp_zero_arg, INITCOND = '{}');

CREATE TABLE zero_arg_agg_table(f1 int, f2 int[]);
SELECT create_distributed_table('zero_arg_agg_table','f1');
INSERT INTO zero_arg_agg_table VALUES(1, array[1]);
INSERT INTO zero_arg_agg_table VALUES(1, array[11]);

SELECT zero_arg_agg(*) from zero_arg_agg_table;

-- Show that after dropping a table on which functions and aggregates depending on
-- pg_dist_object is consistent on coordinator and worker node.
SELECT pg_identify_object_as_address(classid, objid, objsubid)::text
FROM pg_catalog.pg_dist_object
    EXCEPT
SELECT unnest(result::text[]) AS unnested_result
FROM run_command_on_workers($$SELECT array_agg(pg_identify_object_as_address(classid, objid, objsubid)) from pg_catalog.pg_dist_object$$);

SET citus.create_object_propagation TO automatic;
begin;
    create type typ1 as (a int);
    create or replace function fnagg(a typ1, d double precision) RETURNS typ1 AS $$SELECT 1;$$LANGUAGE sql;
    create aggregate dependent_agg (float8) (stype=typ1, sfunc=fnagg);
commit;
RESET citus.create_object_propagation;

SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%dependent_agg%';$$);

CREATE AGGREGATE newavg (
   sfunc = int4_avg_accum, basetype = int4, stype = _int8,
   finalfunc = int8_avg,
   initcond1 = '{0,0}'
);

SELECT run_command_on_workers($$select aggfnoid from pg_aggregate where aggfnoid::text like '%newavg%';$$);

CREATE TYPE coord AS (x int, y int);

CREATE FUNCTION coord_minx_sfunc(state coord, new coord)
returns coord immutable language plpgsql as $$
BEGIN
   IF (state IS NULL OR new.x < state.x) THEN
     RETURN new;
   ELSE
     RETURN state;
   END IF;
END
$$;

create function coord_minx_finalfunc(state coord)
returns coord immutable language plpgsql as $$
begin return state;
end;
$$;

-- custom aggregate that has the same name as a built-in function, but with a combinefunc
create aggregate min (coord) (
    sfunc = coord_minx_sfunc,
    stype = coord,
    finalfunc = coord_minx_finalfunc,
    combinefunc = coord_minx_sfunc
);

select min((id,val)::coord) from aggdata;

-- SQL must not reach aggregate deserialization. These bytes are a real
-- worker_binary_partial_agg state for string_agg('hello', ',').
CREATE TABLE partial_state_binary AS
SELECT worker_binary_partial_agg('string_agg(text,text)'::regprocedure,
								 ROW('hello'::text, ','::text)) AS state;

SELECT coord_combine_agg('string_agg(text,text)'::regprocedure,
						 state::text::cstring, NULL::text)
FROM partial_state_binary;

SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text)
FROM partial_state_binary;

CREATE VIEW combine_text_view AS
SELECT coord_combine_agg('string_agg(text,text)'::regprocedure,
						 state::text::cstring, NULL::text) AS combined
FROM partial_state_binary;
SELECT * FROM combine_text_view;

CREATE VIEW combine_binary_view AS
SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text) AS combined
FROM partial_state_binary;
SELECT * FROM combine_binary_view;

CREATE FUNCTION combine_atomic(state bytea)
RETURNS text
LANGUAGE sql
BEGIN ATOMIC
	SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
									state, NULL::text);
END;
SELECT combine_atomic(state) FROM partial_state_binary;

-- As a window function there is no Aggref.
SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text) OVER ()
FROM partial_state_binary;

-- Caller bytes from a distributed table reach the coordinator combine step
-- through row-gather, but the aggregate is still the caller's.
CREATE TABLE partial_state_dist (id int, state bytea);
SELECT create_distributed_table('partial_state_dist', 'id');
INSERT INTO partial_state_dist SELECT 1, state FROM partial_state_binary;
SET citus.coordinator_aggregation_strategy TO 'row-gather';
SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text)
FROM partial_state_dist;

-- A role without privileges gets the same errors, and planner-created
-- combines still work for it.
CREATE USER combine_agg_user;
GRANT USAGE ON SCHEMA aggregate_support TO combine_agg_user;
GRANT SELECT ON ALL TABLES IN SCHEMA aggregate_support TO combine_agg_user;
SELECT 1 FROM run_command_on_workers($$
GRANT USAGE ON SCHEMA aggregate_support TO combine_agg_user;
GRANT SELECT ON ALL TABLES IN SCHEMA aggregate_support TO combine_agg_user;
$$);
SET ROLE combine_agg_user;
SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text)
FROM partial_state_binary;
SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text)
FROM partial_state_dist;
SELECT stddev(val)::numeric(10,5) FROM aggdata;
RESET ROLE;
DROP OWNED BY combine_agg_user;
DROP USER combine_agg_user;

-- Distributed internal-state aggregates still combine on the coordinator.
CREATE TABLE aggdata_local AS SELECT * FROM aggdata;

CREATE FUNCTION explain_uses_worker_partial_agg(query text)
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
	plan_text text := '';
	plan_line text;
BEGIN
	FOR plan_line IN EXECUTE format('EXPLAIN (COSTS OFF, VERBOSE) %s', query)
	LOOP
		plan_text := plan_text || plan_line || E'\n';
	END LOOP;
	RETURN plan_text LIKE '%worker\_binary\_partial\_agg%' AND
		   plan_text LIKE '%coord\_binary\_combine\_agg%';
END;
$$;

CREATE FUNCTION sorted_rows(query text)
RETURNS text[]
LANGUAGE plpgsql
AS $$
DECLARE
	r record;
	result_rows text[] := '{}';
BEGIN
	FOR r IN EXECUTE query LOOP
		result_rows := result_rows || r::text;
	END LOOP;
	RETURN ARRAY(SELECT x FROM unnest(result_rows) x ORDER BY x);
END;
$$;

-- Keep this aggregate unordered. ORDER BY makes the coordinator pull rows
-- and run plain string_agg, so coord_binary_combine_agg is never called.
-- unnest() must be outside that aggregate target list.
SELECT (SELECT string_agg(piece, ',' ORDER BY piece)
		FROM (SELECT unnest(string_to_array(combined, ',')) AS piece
			  FROM (SELECT string_agg(val::text, ',') AS combined
					FROM aggdata) s) pieces) =
	   (SELECT string_agg(val::text, ',' ORDER BY val::text)
		FROM aggdata_local
		WHERE val IS NOT NULL) AS string_agg_matches_local;

SELECT (SELECT stddev(val)::numeric(10,5) FROM aggdata) =
	   (SELECT stddev(val)::numeric(10,5) FROM aggdata_local) AS stddev_matches_local;

SELECT explain_uses_worker_partial_agg($$SELECT string_agg(val::text, ',') FROM aggdata$$)
	   AS string_agg_uses_worker_partial;
SELECT explain_uses_worker_partial_agg($$SELECT stddev(val) FROM aggdata$$)
	   AS stddev_uses_worker_partial;

-- Without parameters, the generic plan is cached and reused. With a
-- parameter, Citus keeps using custom plans for multi-shard queries.
PREPARE dist_string_agg AS
SELECT string_agg(val::text, ',') FROM aggdata;
PREPARE dist_stddev(int) AS
SELECT stddev(val)::numeric(10,5) FROM aggdata WHERE id > $1;

CREATE FUNCTION prepared_string_agg_matches()
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
	combined text;
	sorted text;
	expected text;
BEGIN
	EXECUTE 'EXECUTE dist_string_agg' INTO combined;
	SELECT string_agg(piece, ',' ORDER BY piece)
	INTO sorted
	FROM unnest(string_to_array(combined, ',')) AS piece;
	SELECT string_agg(val::text, ',' ORDER BY val::text)
	INTO expected
	FROM aggdata_local
	WHERE val IS NOT NULL;
	RETURN sorted = expected;
END;
$$;

CREATE FUNCTION prepared_stddev_matches()
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
	got numeric;
	expected numeric;
BEGIN
	EXECUTE 'EXECUTE dist_stddev(0)' INTO got;
	SELECT stddev(val)::numeric(10,5) INTO expected FROM aggdata_local;
	RETURN got = expected;
END;
$$;

-- Six executions pass the point where PostgreSQL considers a generic plan.
SELECT prepared_string_agg_matches(), prepared_stddev_matches()
FROM generate_series(1, 6);
SELECT explain_uses_worker_partial_agg('EXECUTE dist_string_agg') AS cached_plan_uses_combine;

CREATE VIEW dist_string_agg_view AS
SELECT string_agg(val::text, ',') AS combined FROM aggdata;
CREATE VIEW dist_stddev_view AS
SELECT stddev(val)::numeric(10,5) AS stddev_val FROM aggdata;

SELECT (SELECT string_agg(piece, ',' ORDER BY piece)
		FROM (SELECT unnest(string_to_array(combined, ',')) AS piece
			  FROM dist_string_agg_view) pieces) =
	   (SELECT string_agg(val::text, ',' ORDER BY val::text)
		FROM aggdata_local
		WHERE val IS NOT NULL) AS view_string_agg_matches;

SELECT (SELECT stddev_val FROM dist_stddev_view) =
	   (SELECT stddev(val)::numeric(10,5) FROM aggdata_local) AS view_stddev_matches;

-- Other planner paths that create the combine aggregate.
SELECT sorted_rows($$SELECT key, stddev(val)::numeric(10,5) FROM aggdata
					 GROUP BY key HAVING var_samp(val) >= 0$$) =
	   sorted_rows($$SELECT key, stddev(val)::numeric(10,5) FROM aggdata_local
					 GROUP BY key HAVING var_samp(val) >= 0$$) AS having_matches,
	   explain_uses_worker_partial_agg($$SELECT key, stddev(val) FROM aggdata
					 GROUP BY key HAVING var_samp(val) >= 0$$) AS having_uses_combine;

SELECT sorted_rows($$WITH s AS MATERIALIZED (SELECT key, stddev(val) sd FROM aggdata GROUP BY key)
					 SELECT key, sd::numeric(10,5) FROM s$$) =
	   sorted_rows($$SELECT key, stddev(val)::numeric(10,5) FROM aggdata_local GROUP BY key$$)
		 AS cte_matches,
	   explain_uses_worker_partial_agg($$WITH s AS MATERIALIZED (SELECT key, stddev(val) sd
					 FROM aggdata GROUP BY key) SELECT key, sd FROM s$$) AS cte_uses_combine;

CREATE TABLE agg_results (key int, sd numeric);
SELECT create_distributed_table('agg_results', 'key');
SELECT explain_uses_worker_partial_agg($$INSERT INTO agg_results
		 SELECT key, stddev(val) FROM aggdata GROUP BY key$$) AS insert_select_uses_combine;
INSERT INTO agg_results SELECT key, stddev(val) FROM aggdata GROUP BY key;
SELECT sorted_rows($$SELECT key, sd::numeric(10,5) FROM agg_results$$) =
	   sorted_rows($$SELECT key, stddev(val)::numeric(10,5) FROM aggdata_local GROUP BY key$$)
		 AS insert_select_matches;

-- A repartition join does not use the binary combine aggregate, and its
-- result must still match.
SET citus.enable_repartition_joins TO on;
SELECT sorted_rows($$SELECT a.key, stddev(b.val)::numeric(10,5) FROM aggdata a
					 JOIN aggdata b ON a.val = b.key GROUP BY a.key$$) =
	   sorted_rows($$SELECT a.key, stddev(b.val)::numeric(10,5) FROM aggdata_local a
					 JOIN aggdata_local b ON a.val = b.key GROUP BY a.key$$)
		 AS repartition_matches;
RESET citus.enable_repartition_joins;

DEALLOCATE dist_string_agg;
DEALLOCATE dist_stddev;

-- The combine aggregate also runs on a worker that plans the query.
SELECT stddev(val)::numeric(10,5) AS expected_stddev FROM aggdata_local \gset
\c - - - :worker_1_port
SELECT stddev(val)::numeric(10,5) = :expected_stddev AS worker_stddev_matches
FROM aggregate_support.aggdata;
DO $$
DECLARE
	plan_text text := '';
	plan_line text;
BEGIN
	FOR plan_line IN EXPLAIN (COSTS OFF, VERBOSE)
		SELECT stddev(val) FROM aggregate_support.aggdata
	LOOP
		plan_text := plan_text || plan_line;
	END LOOP;
	RAISE NOTICE 'worker plan uses coord_binary_combine_agg: %',
		plan_text LIKE '%coord\_binary\_combine\_agg%';
END;
$$;
\c - - - :master_port

set client_min_messages to error;
drop schema aggregate_support cascade;
