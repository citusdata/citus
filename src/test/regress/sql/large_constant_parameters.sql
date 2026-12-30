--
-- LARGE_CONSTANT_PARAMETERS
--
-- Tests citus.enable_parameters_for_large_constants: the queries on the shards
-- refer to constants of at least 1kB as parameters instead of containing them.
--

CREATE SCHEMA large_constant_parameters;
SET search_path TO large_constant_parameters;

SET citus.next_shard_id TO 1695000;
SET citus.shard_count TO 4;
SET citus.shard_replication_factor TO 1;
\a

-- cube is a user-defined type with nearest neighbor search, like the types of pgvector
SET client_min_messages TO WARNING;
CREATE EXTENSION cube;
RESET client_min_messages;

CREATE DOMAIN document AS text CHECK (length(value) > 0);
CREATE TYPE named_document AS (name text, doc text);

CREATE TABLE items (id int, category int, doc text, data jsonb, pos cube, created timestamp);
SELECT create_distributed_table('items', 'id');
CREATE INDEX items_pos ON items USING gist (pos);
INSERT INTO items
SELECT i, i % 5, repeat(chr(97 + i % 3), 1000 + i), jsonb_build_object('key', i % 7, 'text', repeat('x', 1100)),
       cube(array_fill(i::float8, ARRAY[100])), timestamp '2026-01-01' + i * interval '1 day'
FROM generate_series(1, 100) i;

CREATE TABLE categories (category int, name text);
SELECT create_reference_table('categories');
INSERT INTO categories SELECT i, 'category ' || i FROM generate_series(1, 7) i;
ANALYZE items, categories;

-- large constants, in queries we refer to them by their name
CREATE TABLE constants (name text, value text);
INSERT INTO constants VALUES
    ('{text}', repeat('b', 1050)),
    ('{other_text}', repeat('b', 1060)),
    ('{small_text}', repeat('b', 1019)),
    ('{array}', (SELECT array_agg(i)::text FROM generate_series(1, 1000, 3) i)),
    ('{dates}', (SELECT array_agg((date '2026-02-15' + i * interval '1 month')::date)::text FROM generate_series(0, 300) i)),
    ('{json}', jsonb_build_object('key', 3, 'text', repeat('x', 1100))::text),
    ('{cube}', cube(array_fill(41.2::float8, ARRAY[100]), array_fill(41.4::float8, ARRAY[100]))::text),
    ('{cubes}', array_fill(cube(array_fill(7::float8, ARRAY[100])), ARRAY[2])::text),
    ('{composite}', ROW('x', repeat('b', 1050))::named_document::text),
    ('{regclasses}', array_fill('items'::regclass, ARRAY[300])::text);

CREATE FUNCTION add_constants(command text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    constant record;
BEGIN
    FOR constant IN SELECT * FROM constants LOOP
        command := replace(command, constant.name, quote_literal(constant.value));
    END LOOP;
    RETURN command;
END;
$$;

-- shows the queries on the shards and the conditions in their plans, abbreviates large constants
CREATE FUNCTION explain_shard_queries(query text, options text DEFAULT 'VERBOSE, COSTS OFF')
RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE
    line text;
BEGIN
    FOR line IN EXECUTE format('EXPLAIN (%s) %s', options, add_constants(query)) LOOP
        IF line ~ '^\s*(Query|Filter|Order By|Error|INSERT/SELECT method|MERGE INTO copies method):' THEN
            RETURN NEXT regexp_replace(trim(line), '''[^'']{255,}''', '''...''', 'g');
        END IF;
    END LOOP;
END;
$$;

-- returns the result of a query, after checking that it does not depend on the setting
CREATE FUNCTION same_results(query text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    with_constants text;
    with_parameters text;
BEGIN
    SET LOCAL citus.enable_parameters_for_large_constants TO off;
    EXECUTE 'CREATE TEMP TABLE result AS ' || add_constants(query);
    SELECT string_agg(result::text, ' ' ORDER BY result::text) FROM result INTO with_constants;
    DROP TABLE result;

    SET LOCAL citus.enable_parameters_for_large_constants TO on;
    EXECUTE 'CREATE TEMP TABLE result AS ' || add_constants(query);
    SELECT string_agg(result::text, ' ' ORDER BY result::text) FROM result INTO with_parameters;
    DROP TABLE result;

    IF with_constants IS DISTINCT FROM with_parameters THEN
        RETURN format('DIFFERENT: %s, %s', with_constants, with_parameters);
    END IF;
    RETURN with_parameters;
END;
$$;

-- a nearest neighbor search mentions the constant twice, the shards find the same plan
BEGIN;
SET LOCAL citus.propagate_set_commands TO 'local';
SET LOCAL enable_seqscan TO off;
SET LOCAL citus.enable_parameters_for_large_constants TO off;
SELECT explain_shard_queries('SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 3');
SET LOCAL citus.enable_parameters_for_large_constants TO on;
SELECT explain_shard_queries('SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 3');
SELECT explain_shard_queries('SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 3',
                             'ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF');
COMMIT;
SELECT same_results('SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 3');

-- parameters of built-in types do not need a cast, and constants can have the same or different values
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc < {text} OR doc > {other_text} OR doc = {text}');
SELECT same_results('SELECT count(*) FROM items WHERE doc < {text} OR doc > {other_text} OR doc = {text}');
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE id = ANY ({array})');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE id = ANY ({array})');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE data @> {json}');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE pos = ANY ({cubes}::cube[])');
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE (''x'', doc)::named_document < {composite}::named_document');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE (''x'', doc)::named_document < {composite}::named_document');

-- we do not use parameters for small constants
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc < {small_text}');

-- in these cases a parameter would have another meaning or is not allowed
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc < {text} COLLATE "C"');
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc::char(1040) < {text}::char(1040)');
SELECT explain_shard_queries($$SELECT count(*) FROM items WHERE doc < JSON_VALUE(data, '$.name' DEFAULT {text} ON EMPTY)$$);
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE doc < {text} COLLATE "C"');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE doc::char(1040) < {text}::char(1040)');
SELECT same_results($$SELECT count(*), sum(id) FROM items WHERE doc < JSON_VALUE(data, '$.name' DEFAULT {text} ON EMPTY)$$);
SELECT same_results(format('SELECT count(*), sum(id) FROM items, JSON_TABLE(data, ''$'' COLUMNS (key int PATH ''$.key ? (@ > 3 || @ == "%s")'')) WHERE key IS NOT NULL', repeat('x', 1100)));
SET client_min_messages TO WARNING;
SELECT line LIKE '%EXTRACT(bbb%' AS query_has_constant
FROM explain_shard_queries('SELECT count(extract({text} FROM created)) FROM items') line WHERE line LIKE 'Query:%';
RESET client_min_messages;

-- a shard query only has parameters if it mentions all constants
SET citus.explain_all_tasks TO on;
SELECT explain_shard_queries('SELECT id FROM items WHERE (id = 1 AND pos <-> {cube} < 500) OR (id = 2 AND doc < {text})');
SELECT explain_shard_queries('SELECT id FROM items WHERE ((id = 1 AND category = 1) OR (id = 2 AND doc < {text})) AND pos <-> {cube} < 500');
RESET citus.explain_all_tasks;
SELECT same_results('SELECT id FROM items WHERE (id = 1 AND pos <-> {cube} < 500) OR (id = 2 AND doc < {text})');
SELECT same_results('SELECT id FROM items WHERE ((id = 1 AND category = 1) OR (id = 2 AND doc < {text})) AND pos <-> {cube} < 500');

-- we do not use parameters if there are too many constants
SELECT constants, line LIKE '%$1%' AS query_has_parameters
FROM generate_series(100, 101) constants,
     explain_shard_queries((SELECT 'SELECT count(*) FROM items WHERE ' || string_agg(format('doc <> %L', repeat('c', 1100 + i)), ' AND ')
                            FROM generate_series(1, constants) i)) line
WHERE line LIKE 'Query:%' ORDER BY constants;

-- different kinds of queries
SELECT same_results('SELECT category, count(*) FROM items WHERE doc < {text} GROUP BY category HAVING max(doc) < {other_text}');
SELECT same_results('SELECT doc < {text} AS smaller, count(*) FROM items GROUP BY doc < {text}');
SELECT same_results($$SELECT id, length(trim('c' FROM replace(doc, {text}, 'cc'))), count(*) FROM items WHERE id < 4 GROUP BY id, replace(doc, {text}, 'cc')$$);
SELECT same_results('SELECT DISTINCT category, doc < {text} FROM items WHERE id < 7');
SELECT same_results('SELECT id, rank() OVER (PARTITION BY id ORDER BY pos <-> {cube}) FROM items WHERE id < 4');
SELECT same_results('SELECT count(*), sum(i.id) FROM items i JOIN items j USING (id) WHERE i.doc < {text} AND j.doc < {other_text}');
SELECT same_results('SELECT count(*), sum(id) FROM items JOIN categories USING (category) WHERE doc < {text}');
SELECT same_results('SELECT count(*), sum(id) FROM categories LEFT JOIN items ON (items.category = categories.category AND doc < {text})');
SELECT same_results('SELECT count(*), sum(id) FROM (SELECT id FROM items WHERE doc < {text} UNION ALL SELECT id FROM items WHERE doc > {other_text}) u');
SELECT same_results('SELECT count(*), sum(id) FROM (SELECT id, min(pos <-> {cube}) AS distance FROM items GROUP BY id) s WHERE distance < 100');
SELECT same_results('WITH nearest AS MATERIALIZED (SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 5) SELECT count(*), sum(id) FROM items JOIN nearest USING (id) WHERE doc < {text}');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE id IN (SELECT id FROM items WHERE doc < {text}) AND EXISTS (SELECT 1 FROM categories WHERE name > {text})');
SELECT same_results('SELECT count(*), sum(id) FROM items JOIN (VALUES (1, {text}), (2, {other_text})) v(category, doc) USING (category) WHERE items.doc < v.doc');
SELECT same_results('SELECT count(*), sum(id) FROM items JOIN unnest({array}::int[]) u(id) USING (id)');

-- names in constants refer to the same objects on all nodes
SELECT explain_shard_queries($$SELECT count(*) FROM (SELECT DISTINCT id FROM items WHERE to_regclass('large_constant_parameters.items') = ANY ({regclasses}::regclass[])) i$$);
SELECT same_results($$SELECT count(*) FROM (SELECT DISTINCT id FROM items WHERE to_regclass('large_constant_parameters.items') = ANY ({regclasses}::regclass[])) i$$);

-- the encoding of the client does not matter
INSERT INTO items (id, doc) VALUES (101, repeat(chr(233), 600));
SET client_encoding TO 'LATIN1';
SELECT same_results('SELECT id FROM items WHERE doc = repeat(chr(233), 600)');
RESET client_encoding;
DELETE FROM items WHERE id = 101;

-- workers would not use the values of the parameters to plan the query
SET plan_cache_mode TO force_generic_plan;
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc < {text}');
RESET plan_cache_mode;

-- without the binary protocol
SET citus.enable_binary_protocol TO off;
SELECT same_results('SELECT id FROM items ORDER BY pos <-> {cube} LIMIT 3');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE id = ANY ({array})');
SELECT same_results('SELECT count(*), sum(id) FROM items WHERE data @> {json}');
RESET citus.enable_binary_protocol;

-- prepared statements, functions and cursors
SELECT value AS large_cube FROM constants WHERE name = '{cube}' \gset
SELECT value AS large_text FROM constants WHERE name = '{text}' \gset
PREPARE nearest(cube, int) AS SELECT id FROM items ORDER BY pos <-> $1 LIMIT $2;
EXECUTE nearest(:'large_cube', 1);
EXECUTE nearest(:'large_cube', 1);
EXECUTE nearest(:'large_cube', 1);
EXECUTE nearest(:'large_cube', 1);
EXECUTE nearest(:'large_cube', 1);
EXECUTE nearest(:'large_cube', 2);
EXECUTE nearest('(7)', 1);
BEGIN;
SET LOCAL citus.propagate_set_commands TO 'local';
SET LOCAL enable_seqscan TO off;
SELECT explain_shard_queries('EXECUTE nearest({cube}, 1)');
SELECT explain_shard_queries('EXECUTE nearest({cube}, 1)', 'ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF');
COMMIT;
PREPARE smaller AS SELECT count(*) FROM items WHERE doc < :'large_text';
EXECUTE smaller;
EXECUTE smaller;
SELECT value AS large_dates FROM constants WHERE name = '{dates}' \gset
PREPARE on_dates AS SELECT count(*) FROM items WHERE created::date = ANY (:'large_dates'::date[]);
EXECUTE on_dates;
SET datestyle TO 'German';
EXECUTE on_dates;
SELECT explain_shard_queries('EXECUTE on_dates');
RESET datestyle;
PREPARE smaller_document(document) AS SELECT count(*) FROM (SELECT DISTINCT id FROM items WHERE doc < $1) i;
SELECT explain_shard_queries('EXECUTE smaller_document({text})');
EXECUTE smaller_document(:'large_text');

CREATE FUNCTION count_smaller(limit_doc text) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    result bigint;
BEGIN
    SELECT count(*) INTO result FROM items WHERE doc < limit_doc;
    RETURN result;
END;
$$;
SELECT count_smaller(:'large_text');

BEGIN;
DECLARE nearest_items CURSOR FOR SELECT id FROM items ORDER BY pos <-> :'large_cube' LIMIT 4;
FETCH 1 FROM nearest_items;
FETCH 2 FROM nearest_items;
COMMIT;

-- one shard after the other
BEGIN;
SET LOCAL citus.multi_shard_modify_mode TO 'sequential';
SELECT id FROM items ORDER BY pos <-> :'large_cube' LIMIT 3;
COMMIT;

-- the executor returns rows before it sends the queries of all shards
SET citus.shard_count TO 16;
CREATE TABLE points (id int, pos cube);
SELECT create_distributed_table('points', 'id', colocate_with => 'none');
INSERT INTO points SELECT id, pos FROM items;
SET citus.enable_sorted_merge TO off;
SET citus.executor_batch_size TO 1;
SET citus.max_adaptive_executor_pool_size TO 1;
SELECT id FROM points WHERE pos <-> :'large_cube' < 105 ORDER BY id;
RESET citus.max_adaptive_executor_pool_size;
RESET citus.executor_batch_size;
RESET citus.enable_sorted_merge;

-- queries of shards that become part of other queries
SET citus.enable_repartition_joins TO on;
SELECT same_results('SELECT count(*), sum(i.id) FROM items i JOIN items j ON (i.category = j.category) WHERE i.doc < {text} AND j.doc > {text}');
SELECT same_results('SELECT i.id, j.id AS other_id FROM items i JOIN items j ON (i.category = j.category) ORDER BY i.pos <-> {cube}, j.pos <-> {cube} LIMIT 3');
SET citus.enable_single_hash_repartition_joins TO on;
SELECT same_results('SELECT count(*), sum(i.id) FROM items i JOIN items j ON (i.id = j.category) WHERE i.doc < {text} AND j.doc > {text}');
RESET citus.enable_single_hash_repartition_joins;
RESET citus.enable_repartition_joins;

CREATE TABLE copies (id int, doc text);
SELECT create_distributed_table('copies', 'id', colocate_with => 'items');
SELECT explain_shard_queries('INSERT INTO copies SELECT id + 1000, doc FROM items WHERE doc < {text}');
BEGIN;
SET LOCAL citus.propagate_set_commands TO 'local';
SET LOCAL enable_seqscan TO off;
SELECT explain_shard_queries('INSERT INTO copies SELECT id + 2000, doc FROM items ORDER BY pos <-> {cube} LIMIT 3');
COMMIT;
SELECT explain_shard_queries('MERGE INTO copies USING (SELECT id + 3000 AS id, doc FROM items WHERE doc < {text}) s ON (copies.id = s.id) WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.doc)');
INSERT INTO copies SELECT id, doc FROM items WHERE doc < :'large_text';
INSERT INTO copies SELECT id + 1000, doc FROM items WHERE doc < :'large_text';
INSERT INTO copies SELECT id + 2000, doc FROM items ORDER BY pos <-> :'large_cube' LIMIT 3;
MERGE INTO copies USING (SELECT id + 3000 AS id, doc FROM items WHERE doc < :'large_text') s ON (copies.id = s.id)
WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.doc);
SELECT id / 1000 AS part, count(*), sum(id) FROM copies GROUP BY 1 ORDER BY 1;
UPDATE copies SET doc = 'x' WHERE doc < :'large_text';
DELETE FROM copies WHERE doc < :'large_text' OR doc = 'x';
SELECT count(*) FROM copies;

-- we do not send the conditions of policies to the shards, so their constants do not need a parameter
CREATE USER large_constant_user;
GRANT USAGE ON SCHEMA large_constant_parameters TO large_constant_user;
GRANT SELECT ON items, constants TO large_constant_user;
CREATE POLICY near_items ON items FOR SELECT TO large_constant_user USING (pos <-> :'large_cube' < 50);
ALTER TABLE items ENABLE ROW LEVEL SECURITY;
SET ROLE large_constant_user;
SELECT count(*), sum(id) FROM items;
SELECT count(*), sum(id) FROM items WHERE doc < :'large_text';
SELECT count(*), sum(id) FROM (SELECT DISTINCT id FROM items) i;
SELECT explain_shard_queries('SELECT count(*) FROM items WHERE doc < {text}');
SELECT explain_shard_queries('SELECT count(*) FROM (SELECT DISTINCT id FROM items WHERE doc < {text}) i');
RESET ROLE;

-- local execution on a worker
\c - - - :worker_1_port
SET search_path TO large_constant_parameters;
BEGIN;
SET LOCAL citus.log_local_commands TO on;
SELECT id FROM items ORDER BY pos <-> :'large_cube' LIMIT 3;
SET LOCAL citus.log_local_commands TO off;
SELECT count(*), sum(id) FROM items WHERE (id = 1 AND pos <-> :'large_cube' < 500) OR (id = 2 AND doc < :'large_text') OR id > 90;
-- shards on this node use the same rounded numbers as shards on other nodes
SET LOCAL extra_float_digits TO 1;
SELECT array_agg(i / 7::float8) AS large_floats FROM generate_series(1, 200) i \gset
SELECT count(*) FROM items WHERE id / 7::float8 = ANY (:'large_floats');
SET LOCAL extra_float_digits TO 0;
SELECT count(*) FROM items WHERE id / 7::float8 = ANY (:'large_floats');
SET LOCAL citus.enable_parameters_for_large_constants TO off;
SELECT count(*) FROM items WHERE id / 7::float8 = ANY (:'large_floats');
COMMIT;
\c - - - :master_port

SET client_min_messages TO WARNING;
DROP SCHEMA large_constant_parameters CASCADE;
DROP USER large_constant_user;
