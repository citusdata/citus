--
-- COORD_COMBINE_AGG_INTERNAL
--
-- These cases need the current Citus library. A 14.x coordinator still
-- returns only "coord_combine_agg_sfunc does not support aggregates with
-- INTERNAL transition state" and does not plan coord_binary_combine_agg
-- for these aggregates. Keep this file in multi_1_create_citus_schedule
-- so N-1 runs do not execute it.
--

CREATE SCHEMA coord_combine_agg_internal;
SET search_path TO coord_combine_agg_internal;
SET citus.coordinator_aggregation_strategy TO 'disabled';
SET citus.next_shard_id TO 91050500;

CREATE TABLE aggdata (id int, key int, val int, valf float8);
SELECT create_distributed_table('aggdata', 'id');
INSERT INTO aggdata (id, key, val, valf) VALUES (1, 1, 2, 11.2), (2, 1, NULL, 2.1), (3, 2, 2, 3.22), (4, 2, 3, 4.23), (5, 2, 5, 5.25), (6, 3, 4, 63.4), (7, 5, NULL, 75), (8, 6, NULL, NULL), (9, 6, NULL, 96), (10, 7, 8, 1078), (11, 9, 0, 1.19);

-- SQL must not reach aggregate deserialization. These bytes are a real
-- worker_binary_partial_agg state for string_agg('hello', ',').
CREATE TABLE partial_state_binary AS
SELECT worker_binary_partial_agg('string_agg(text,text)'::regprocedure,
								 ROW('hello'::text, ','::text)) AS state;

SELECT coord_combine_agg('string_agg(text,text)'::regprocedure,
						 state::text::cstring, NULL::text)
FROM partial_state_binary;
-- The text form must fail as feature_not_supported (0A000), not XX000.
DO $$
DECLARE
	state bytea;
BEGIN
	SELECT partial_state_binary.state INTO state FROM partial_state_binary;
	PERFORM coord_combine_agg('string_agg(text,text)'::regprocedure,
							  state::text::cstring, NULL::text);
	RAISE EXCEPTION 'text form did not fail';
EXCEPTION
	WHEN feature_not_supported THEN
		RAISE NOTICE 'text form sqlstate %', SQLSTATE;
END;
$$;

SELECT coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
								state, NULL::text)
FROM partial_state_binary;
-- The binary form must fail with the same SQLSTATE.
DO $$
DECLARE
	state bytea;
BEGIN
	SELECT partial_state_binary.state INTO state FROM partial_state_binary;
	PERFORM coord_binary_combine_agg('string_agg(text,text)'::regprocedure,
									 state, NULL::text);
	RAISE EXCEPTION 'binary form did not fail';
EXCEPTION
	WHEN feature_not_supported THEN
		RAISE NOTICE 'binary form sqlstate %', SQLSTATE;
END;
$$;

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
GRANT USAGE ON SCHEMA coord_combine_agg_internal TO combine_agg_user;
GRANT SELECT ON ALL TABLES IN SCHEMA coord_combine_agg_internal TO combine_agg_user;
SELECT 1 FROM run_command_on_workers($$
GRANT USAGE ON SCHEMA coord_combine_agg_internal TO combine_agg_user;
GRANT SELECT ON ALL TABLES IN SCHEMA coord_combine_agg_internal TO combine_agg_user;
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
FROM coord_combine_agg_internal.aggdata;
DO $$
DECLARE
	plan_text text := '';
	plan_line text;
BEGIN
	FOR plan_line IN EXPLAIN (COSTS OFF, VERBOSE)
		SELECT stddev(val) FROM coord_combine_agg_internal.aggdata
	LOOP
		plan_text := plan_text || plan_line;
	END LOOP;
	RAISE NOTICE 'worker plan uses coord_binary_combine_agg: %',
		plan_text LIKE '%coord\_binary\_combine\_agg%';
END;
$$;
\c - - - :master_port

set client_min_messages to error;
drop schema coord_combine_agg_internal cascade;
