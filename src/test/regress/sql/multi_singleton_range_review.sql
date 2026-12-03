\set ECHO none
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages TO warning;
CREATE SCHEMA singleton_range_review;
SET search_path TO singleton_range_review;
SET citus.shard_replication_factor TO 1;
SET citus.shard_count TO 4;
SET citus.enable_fast_path_router_planner TO off;
CREATE TEMP TABLE review_results(case_name text, passed boolean, detail text);

-- Range shards expose unsafe rounding of reversed mixed-type inequalities.
CREATE TABLE review_range(k integer);
SELECT create_distributed_table('review_range', 'k', 'range') IS NOT NULL AS table_created \gset
CALL public.create_range_partitioned_shards('review_range', '{-3,0}', '{-1,3}');
INSERT INTO review_range SELECT generate_series(-3,3);
INSERT INTO review_results
SELECT 'fractional_lower',
       (SELECT array_agg(k ORDER BY k) FROM review_range WHERE 2.7::numeric < k)
       IS NOT DISTINCT FROM ARRAY[3], NULL;
INSERT INTO review_results
SELECT 'fractional_upper',
       (SELECT array_agg(k ORDER BY k) FROM review_range WHERE -2.7::numeric > k)
       IS NOT DISTINCT FROM ARRAY[-3], NULL;

CREATE TABLE review_hash(k integer, touched boolean DEFAULT false);
SELECT create_distributed_table('review_hash', 'k') IS NOT NULL AS table_created \gset
INSERT INTO review_hash(k) SELECT generate_series(-3,3);

-- A mixed-type bound must not suppress an equally tight eligible bound.
INSERT INTO review_results
SELECT 'upper_tie_mixed_first', public.explain_has_single_task(
    'EXPLAIN (COSTS OFF) SELECT * FROM review_hash WHERE k <= 2::bigint AND k BETWEEN 2 AND 2'), NULL;
INSERT INTO review_results
SELECT 'upper_tie_mixed_last', public.explain_has_single_task(
    'EXPLAIN (COSTS OFF) SELECT * FROM review_hash WHERE k BETWEEN 2 AND 2 AND k <= 2::bigint'), NULL;
INSERT INTO review_results
SELECT 'lower_tie_mixed_first', public.explain_has_single_task(
    'EXPLAIN (COSTS OFF) SELECT * FROM review_hash WHERE k >= 2::bigint AND k BETWEEN 2 AND 2'), NULL;
INSERT INTO review_results
SELECT 'lower_tie_mixed_last', public.explain_has_single_task(
    'EXPLAIN (COSTS OFF) SELECT * FROM review_hash WHERE k BETWEEN 2 AND 2 AND k >= 2::bigint'), NULL;

-- EXPLAIN-only coverage: a local btree equality operator without a commutator.
SET citus.enable_ddl_propagation TO off;
CREATE OPERATOR === (
    LEFTARG = integer, RIGHTARG = integer, FUNCTION = pg_catalog.int4eq
);
CREATE OPERATOR CLASS review_int4_ops FOR TYPE integer USING btree AS
    OPERATOR 1 pg_catalog.<,
    OPERATOR 2 pg_catalog.<=,
    OPERATOR 3 ===,
    OPERATOR 4 pg_catalog.>=,
    OPERATOR 5 pg_catalog.>,
    FUNCTION 1 pg_catalog.btint4cmp(integer,integer);
SET citus.enable_ddl_propagation TO on;
INSERT INTO review_results
SELECT 'reversed_equality_no_commutator', public.explain_has_single_task(
    'EXPLAIN (COSTS OFF) SELECT * FROM review_hash WHERE 2 OPERATOR(singleton_range_review.===) k'), NULL;

-- Only the specific forced-delegation key error counts as rejection.
CREATE FUNCTION review_multikey_update(a integer) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        UPDATE singleton_range_review.review_hash SET touched = true
        WHERE k BETWEEN 2 AND 2 OR k BETWEEN -3 AND -2;
        -- Roll back the write even if the baseline incorrectly permits it.
        RAISE EXCEPTION 'review multikey update was allowed';
    EXCEPTION
        WHEN feature_not_supported THEN
            IF SQLERRM LIKE 'queries must filter by the distribution argument%' THEN
                RETURN true;
            END IF;
            RAISE;
        WHEN raise_exception THEN
            IF SQLERRM = 'review multikey update was allowed' THEN
                RETURN false;
            END IF;
            RAISE;
    END;
END;
$$;
DO $$ BEGIN
    PERFORM create_distributed_function(
        'review_multikey_update(integer)', 'a',
        colocate_with := 'review_hash', force_delegation := true);
    PERFORM public.wait_until_metadata_sync(30000);
END $$;
DO $$
DECLARE rejected boolean;
BEGIN
    SELECT * INTO rejected FROM review_multikey_update(2);
    INSERT INTO review_results VALUES ('multikey_update_rejected', rejected, NULL);
EXCEPTION WHEN OTHERS THEN
    INSERT INTO review_results VALUES ('multikey_update_rejected', false,
        SQLSTATE || ': ' || SQLERRM);
END $$;
INSERT INTO review_results
SELECT 'multikey_update_rolled_back', NOT EXISTS(
    SELECT 1 FROM review_hash WHERE touched), NULL;

SELECT case_name, passed FROM review_results ORDER BY case_name;
SELECT 'unexpected_error', detail FROM review_results WHERE detail IS NOT NULL;
DROP TABLE review_range, review_hash;
DROP FUNCTION review_multikey_update(integer);
SET citus.enable_ddl_propagation TO off;
DROP OPERATOR CLASS review_int4_ops USING btree;
DROP OPERATOR FAMILY review_int4_ops USING btree;
DROP OPERATOR === (integer, integer);
SET citus.enable_ddl_propagation TO on;
DROP TABLE review_results;
SET search_path TO public;
DROP SCHEMA singleton_range_review;
RESET citus.enable_fast_path_router_planner;
RESET citus.shard_count;
RESET citus.shard_replication_factor;
RESET client_min_messages;
\pset format aligned
\pset tuples_only off
\set QUIET 0
\set ECHO all
