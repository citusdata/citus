--
-- METADATA_SYNC_PARALLEL
--
-- Tests syncing metadata over multiple connections per node in nontransactional mode
-- (citus.metadata_sync_connections_per_node).
--
-- We sync the same objects to a new node first over a single connection and then over
-- multiple connections, and expect to have the same objects on the node in both cases.
--

CREATE SCHEMA metadata_sync_parallel;
SET search_path TO metadata_sync_parallel;
SET citus.next_shard_id TO 9500000;
SET citus.shard_count TO 2;
SET citus.shard_replication_factor TO 1;

-- store the current sequence values to restart them before adding the node back
SELECT nextval('pg_catalog.pg_dist_groupid_seq') - 1 AS last_group_id \gset
SELECT nextval('pg_catalog.pg_dist_node_nodeid_seq') - 1 AS last_node_id \gset

-- create all objects while worker 2 is not in the cluster
SELECT citus_remove_node('localhost', :worker_2_port);

-- Returns a digest of the definitions of the objects in the schemas whose names match
-- schema_pattern, for each kind of object.
CREATE FUNCTION object_definitions(schema_pattern text)
RETURNS TABLE (kind text, object_count bigint, digest text)
LANGUAGE sql SET search_path = pg_catalog
AS $func$
    WITH relations AS (
        SELECT c.* FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname LIKE schema_pattern AND NOT relation_is_a_known_shard(c.oid)
    ),
    definitions(kind, definition) AS (
        SELECT 'relation', format('%s %s %s %s %s', oid::regclass, relkind,
                                  relowner::regrole, relacl, relrowsecurity)
        FROM relations
        UNION ALL
        SELECT 'column', format('%s %s %s %s %s %s %s', attrelid::regclass, attname,
                                format_type(atttypid, atttypmod), attnotnull, attidentity,
                                attgenerated, pg_get_expr(adbin, adrelid))
        FROM relations
        JOIN pg_attribute ON attrelid = relations.oid
        LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum
        WHERE attnum > 0 AND NOT attisdropped
        UNION ALL
        SELECT 'constraint', format('%s %s %s', conrelid::regclass, conname,
                                    pg_get_constraintdef(pg_constraint.oid))
        FROM relations JOIN pg_constraint ON conrelid = relations.oid
        UNION ALL
        SELECT 'index', pg_get_indexdef(indexrelid)
        FROM relations JOIN pg_index ON indrelid = relations.oid
        UNION ALL
        SELECT 'trigger', pg_get_triggerdef(pg_trigger.oid)
        FROM relations JOIN pg_trigger ON tgrelid = relations.oid
        WHERE NOT tgisinternal
        UNION ALL
        SELECT 'policy', format('%s %s %s', polrelid::regclass, polname,
                                pg_get_expr(polqual, polrelid))
        FROM relations JOIN pg_policy ON polrelid = relations.oid
        UNION ALL
        SELECT 'partition', format('%s %s %s', inhrelid::regclass, inhparent::regclass,
                                   pg_get_expr(relpartbound, relations.oid))
        FROM relations JOIN pg_inherits ON inhrelid = relations.oid
        WHERE relispartition
        UNION ALL
        SELECT 'view', pg_get_viewdef(oid) FROM relations WHERE relkind = 'v'
        UNION ALL
        SELECT 'statistics', pg_get_statisticsobjdef(pg_statistic_ext.oid)
        FROM relations JOIN pg_statistic_ext ON stxrelid = relations.oid
        UNION ALL
        SELECT 'owned sequence', format('%s %s %s', objid::regclass, refobjid::regclass,
                                        refobjsubid)
        FROM relations JOIN pg_depend ON objid = relations.oid
        WHERE relkind = 'S' AND classid = 'pg_class'::regclass AND
              refclassid = 'pg_class'::regclass AND deptype IN ('a', 'i')
        UNION ALL
        SELECT 'function', pg_get_functiondef(p.oid)
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname LIKE schema_pattern AND prolang <> (SELECT oid FROM pg_language WHERE lanname = 'c')
        UNION ALL
        SELECT 'type', format('%s %s %s', t.oid::regtype, typtype, typbasetype::regtype)
        FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname LIKE schema_pattern AND typtype IN ('d', 'e')
        UNION ALL
        SELECT 'citus table', format('%s %s %s %s', logicalrelid, partmethod, colocationid,
                                     repmodel)
        FROM relations JOIN pg_dist_partition ON logicalrelid = relations.oid
    )
    SELECT kind, count(*), md5(string_agg(definition, E'\n' ORDER BY definition))
    FROM definitions GROUP BY kind
$func$;

CREATE TYPE color AS ENUM ('red', 'green');
CREATE DOMAIN positive_int AS int CHECK (value > 0);
CREATE SEQUENCE shared_sequence;
CREATE FUNCTION add_one(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 + 1';

-- tables with different kinds of dependencies
\set ECHO none
SELECT format('CREATE TABLE table_%s (id bigserial PRIMARY KEY, a positive_int, b color, '
              'c int DEFAULT nextval(''shared_sequence''), d int DEFAULT add_one(1), '
              'e bigint GENERATED ALWAYS AS IDENTITY)', i)
FROM generate_series(1, 15) i \gexec
SELECT format('CREATE INDEX ON table_%s (add_one(a))', i) FROM generate_series(1, 15) i \gexec
SELECT count(create_distributed_table(format('table_%s', i), 'id')) AS tables
FROM generate_series(1, 15) i;
SELECT format('CREATE VIEW view_%1$s AS SELECT id, a FROM table_%1$s', i)
FROM generate_series(1, 15) i \gexec
-- dropping these tables in parallel could cause a deadlock, because they have foreign keys
-- to each other and there are views that depend on two of them
SELECT format('ALTER TABLE table_%s ADD FOREIGN KEY (id) REFERENCES table_%s (id)', i, i % 15 + 1)
FROM generate_series(1, 15) i \gexec
ALTER TABLE table_1 ADD FOREIGN KEY (id) REFERENCES table_15 (id);
SELECT format('CREATE VIEW view_on_views_%1$s AS SELECT id FROM view_%1$s JOIN view_%2$s USING (id)', i, i % 15 + 1)
FROM generate_series(1, 15) i \gexec
\set ECHO all
CREATE STATISTICS table_1_statistics (dependencies) ON a, d FROM table_1;

-- We should create the following tables after the functions that their policies call. The
-- functions themselves can only be created after a type or after two extensions.
CREATE FUNCTION is_allowed(color) RETURNS bool LANGUAGE sql STABLE AS 'SELECT $1 = ''red''';
CREATE TABLE policy_calls_function (id int);
SELECT create_distributed_table('policy_calls_function', 'id');
ALTER TABLE policy_calls_function ENABLE ROW LEVEL SECURITY;
CREATE POLICY allow_red ON policy_calls_function USING (is_allowed('red'));
CREATE POLICY allow_positive ON policy_calls_function USING (id > 0);

SET client_min_messages TO WARNING;
CREATE SCHEMA metadata_sync_parallel_ext;
CREATE EXTENSION cube SCHEMA metadata_sync_parallel_ext;
CREATE EXTENSION earthdistance SCHEMA metadata_sync_parallel_ext;
RESET client_min_messages;
CREATE TABLE policy_calls_extension_function (id int);
SELECT create_distributed_table('policy_calls_extension_function', 'id');
ALTER TABLE policy_calls_extension_function ENABLE ROW LEVEL SECURITY;
CREATE POLICY allow_all ON policy_calls_extension_function
USING (metadata_sync_parallel_ext.earth() > 0);

-- PostgreSQL truncates the names of the array types of those tables to the same name
\set ECHO none
SELECT format('CREATE TABLE %s (id int)', 'long_' || repeat('x', 57) || i)
FROM generate_series(1, 9) i \gexec
SELECT count(create_distributed_table('long_' || repeat('x', 57) || i, 'id')) AS tables
FROM generate_series(1, 9) i;
\set ECHO all

-- partitions, foreign keys and a trigger on a Citus local table
CREATE TABLE reference_table (id int PRIMARY KEY);
SELECT create_reference_table('reference_table');
CREATE TABLE partitioned_table (id int REFERENCES reference_table (id), day int, PRIMARY KEY (id, day))
PARTITION BY RANGE (day);
\set ECHO none
SELECT format('CREATE TABLE partition_%1$s PARTITION OF partitioned_table FOR VALUES FROM (%1$s) TO (%2$s)', i, i + 1)
FROM generate_series(1, 10) i \gexec
\set ECHO all
CREATE TABLE partition_default PARTITION OF partitioned_table DEFAULT;
SELECT create_distributed_table('partitioned_table', 'id');
CREATE FUNCTION do_nothing() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END;$$;
CREATE TABLE local_table (id int);
CREATE TRIGGER local_table_trigger BEFORE INSERT ON local_table FOR EACH ROW EXECUTE FUNCTION do_nothing();
SELECT citus_add_local_table_to_metadata('local_table');

-- distributed schemas
SET citus.enable_schema_based_sharding TO ON;
\set ECHO none
SELECT format('CREATE SCHEMA metadata_sync_parallel_%s', i) FROM generate_series(1, 5) i \gexec
SELECT format('CREATE TABLE metadata_sync_parallel_%s.a (id bigserial PRIMARY KEY)', i)
FROM generate_series(1, 5) i \gexec
SELECT format('CREATE TABLE metadata_sync_parallel_%1$s.b (id bigint REFERENCES metadata_sync_parallel_%1$s.a (id))', i)
FROM generate_series(1, 5) i \gexec
SELECT format('CREATE TABLE metadata_sync_parallel_1.many_%s (id int)', i) FROM generate_series(1, 60) i \gexec
SELECT format('CREATE INDEX ON metadata_sync_parallel_1.many_%s (id)', i)
FROM generate_series(1, 10) i, generate_series(1, 5) \gexec
\set ECHO all
RESET citus.enable_schema_based_sharding;

--
-- add worker 2 by using a single connection
--
SET citus.metadata_sync_mode TO 'nontransactional';
ALTER SEQUENCE pg_catalog.pg_dist_groupid_seq RESTART :last_group_id;
ALTER SEQUENCE pg_catalog.pg_dist_node_nodeid_seq RESTART :last_node_id;
SELECT 1 FROM citus_add_node('localhost', :worker_2_port);

\c - - - :worker_2_port
SELECT jsonb_object_agg(kind, digest) AS digests
FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%') \gset

-- remove worker 2, and then everything that is created on it
\c - - - :master_port
SELECT citus_remove_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SET citus.enable_ddl_propagation TO OFF;
SET client_min_messages TO WARNING;
DROP SCHEMA metadata_sync_parallel, metadata_sync_parallel_ext, metadata_sync_parallel_1,
            metadata_sync_parallel_2, metadata_sync_parallel_3, metadata_sync_parallel_4,
            metadata_sync_parallel_5 CASCADE;

-- Record the backends that create the shell tables. The first backend that creates one
-- of table_1 .. table_15 waits until another backend also creates one of them, or gives
-- up after 10 seconds.
CREATE SCHEMA sync_probe;
CREATE TABLE sync_probe.created_tables (pid int, table_name text);
CREATE SEQUENCE sync_probe.started_tables;
CREATE SEQUENCE sync_probe.attempts;
CREATE TABLE sync_probe.settings AS
SELECT 0 AS failure_count, '40P01'::text AS error_code, 0 AS drop_failure_count;
CREATE FUNCTION sync_probe.on_create_table() RETURNS event_trigger LANGUAGE plpgsql
AS $$
DECLARE
    created_table text;
    settings record;
BEGIN
    SELECT object_identity INTO created_table FROM pg_event_trigger_ddl_commands()
    WHERE command_tag = 'CREATE TABLE' AND schema_name LIKE 'metadata\_sync\_parallel%';
    IF created_table IS NULL THEN
        RETURN;
    END IF;
    INSERT INTO sync_probe.created_tables VALUES (pg_backend_pid(), created_table);

    IF created_table LIKE 'metadata\_sync\_parallel.table\_%' THEN
        PERFORM nextval('sync_probe.started_tables');
        FOR i IN 1..1000 LOOP
            EXIT WHEN (SELECT last_value FROM sync_probe.started_tables) > 1;
            PERFORM pg_sleep(0.01);
        END LOOP;
    END IF;

    -- sequences are not transactional, so this also counts the failed attempts
    SELECT * INTO settings FROM sync_probe.settings;
    IF created_table = 'metadata_sync_parallel.table_7' AND
       nextval('sync_probe.attempts') <= settings.failure_count THEN
        RAISE EXCEPTION 'injected failure' USING ERRCODE = settings.error_code;
    END IF;
END $$;
CREATE EVENT TRIGGER on_create_table ON ddl_command_end WHEN TAG IN ('CREATE TABLE')
EXECUTE FUNCTION sync_probe.on_create_table();

-- also count the commands that create the shell tables, including the failed ones
CREATE SEQUENCE sync_probe.commands;
CREATE FUNCTION sync_probe.before_create_table() RETURNS event_trigger LANGUAGE plpgsql
AS $$
BEGIN
    IF current_query() LIKE '%CREATE TABLE metadata\_sync\_parallel%' THEN
        PERFORM nextval('sync_probe.commands');
    END IF;
END $$;
CREATE EVENT TRIGGER before_create_table ON ddl_command_start WHEN TAG IN ('CREATE TABLE')
EXECUTE FUNCTION sync_probe.before_create_table();

--
-- add worker 2 by using multiple connections
--
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
ALTER SEQUENCE pg_catalog.pg_dist_groupid_seq RESTART :last_group_id;
ALTER SEQUENCE pg_catalog.pg_dist_node_nodeid_seq RESTART :last_node_id;
SELECT 1 FROM citus_add_node('localhost', :worker_2_port);

\c - - - :worker_2_port
SELECT kind, digest = :'digests'::jsonb ->> kind AS same, object_count > 0 AS nonempty
FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%')
ORDER BY kind;

-- We created each table once over multiple connections. None of the commands failed, so
-- we never tried to create a table before the objects that it depends on.
SELECT count(*) = count(DISTINCT table_name) AS created_once,
       count(DISTINCT pid) > 1 AS multiple_connections,
       count(*) = (SELECT last_value FROM sync_probe.commands) AS no_failed_commands
FROM sync_probe.created_tables;

-- but we created the tables with long names over the same connection
SELECT count(*) AS tables, count(DISTINCT pid) AS connections
FROM sync_probe.created_tables WHERE table_name LIKE '%.long\_%';

--
-- Sync the same node again, which first drops the existing shell tables.
--
-- Wrap the function that drops a shell table. The first backend that drops a table waits
-- until another backend also starts dropping, or fails after 10 seconds.
SET citus.enable_ddl_propagation TO OFF;
CREATE TABLE sync_probe.dropped_tables (pid int, transaction_id xid8, table_name text, index_count int);
CREATE TABLE sync_probe.objects_before_drop (view_count int, foreign_key_count int);
CREATE SEQUENCE sync_probe.dropping_backends;
CREATE SEQUENCE sync_probe.drop_attempts;
CREATE SEQUENCE sync_probe.committed_drops;
CREATE FUNCTION sync_probe.drop_shell_table(text) RETURNS void
LANGUAGE c STRICT AS '$libdir/citus', 'worker_drop_shell_table';
CREATE OR REPLACE FUNCTION pg_catalog.worker_drop_shell_table(table_name text) RETURNS void
LANGUAGE plpgsql STRICT AS $$
BEGIN
    IF current_setting('sync_probe.is_dropping', true) IS DISTINCT FROM 'true' THEN
        PERFORM set_config('sync_probe.is_dropping', 'true', false);

        -- no table is dropped before two backends do this
        INSERT INTO sync_probe.objects_before_drop VALUES (
            (SELECT count(*) FROM pg_views
             WHERE schemaname = 'metadata_sync_parallel' AND viewname LIKE 'view\_on\_views\_%'),
            (SELECT count(*) FROM pg_constraint
             WHERE contype = 'f' AND
                   conrelid::regclass::text LIKE 'metadata\_sync\_parallel.table\_%'));
        PERFORM nextval('sync_probe.dropping_backends');
        FOR i IN 1..1000 LOOP
            EXIT WHEN (SELECT last_value FROM sync_probe.dropping_backends) > 1;
            PERFORM pg_sleep(0.01);
        END LOOP;
        IF (SELECT last_value FROM sync_probe.dropping_backends) <= 1 THEN
            -- use an error code for which the command is not sent again
            RAISE EXCEPTION 'no other backend is dropping tables' USING ERRCODE = '57014';
        END IF;
    END IF;

    -- The tables of a distributed schema are all dropped by the same backend. When it drops
    -- the 55th one, it should have already committed some of the others.
    IF table_name LIKE 'metadata\_sync\_parallel\_1.many\_%' AND
       (SELECT count(*) = 54 FROM sync_probe.dropped_tables d
        WHERE d.table_name LIKE 'metadata\_sync\_parallel\_1.many\_%') AND
       nextval('sync_probe.drop_attempts') <= (SELECT drop_failure_count FROM sync_probe.settings) THEN
        PERFORM setval('sync_probe.committed_drops', greatest(count(*), 1))
        FROM sync_probe.dropped_tables
        WHERE pid = pg_backend_pid() AND transaction_id <> pg_current_xact_id();
        RAISE EXCEPTION 'injected failure while dropping';
    END IF;

    INSERT INTO sync_probe.dropped_tables
    SELECT pg_backend_pid(), pg_current_xact_id(), table_name, count(*)
    FROM pg_index WHERE indrelid = table_name::regclass;
    PERFORM sync_probe.drop_shell_table(table_name);
END $$;

-- Record how many of the old shell tables are left each time we create a schema. Do not
-- count the new ones, because we can create them at the same time as a schema that depends
-- on a role, and other tests leave such schemas behind.
CREATE TABLE sync_probe.old_tables AS
SELECT logicalrelid::oid AS oid FROM pg_dist_partition
WHERE logicalrelid::text LIKE 'metadata\_sync\_parallel%';
CREATE TABLE sync_probe.remaining_tables (table_count int);
CREATE FUNCTION sync_probe.before_create_schema() RETURNS event_trigger LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO sync_probe.remaining_tables
    SELECT count(*) FROM pg_class JOIN sync_probe.old_tables USING (oid);
END $$;
CREATE EVENT TRIGGER before_create_schema ON ddl_command_start WHEN TAG IN ('CREATE SCHEMA')
EXECUTE FUNCTION sync_probe.before_create_schema();

-- cleaning up the node should not fire event triggers, no matter how they are enabled
CREATE FUNCTION sync_probe.reject_command() RETURNS event_trigger LANGUAGE plpgsql
AS $$BEGIN RAISE EXCEPTION 'rejected %', tg_tag; END $$;
CREATE EVENT TRIGGER reject_drop_view ON ddl_command_start WHEN TAG IN ('DROP VIEW')
EXECUTE FUNCTION sync_probe.reject_command();
ALTER EVENT TRIGGER reject_drop_view ENABLE ALWAYS;

-- a view should not be dropped only because there is a rule on the table that it selects from
CREATE TABLE sync_probe.local_table (id int);
CREATE RULE local_table_rule AS ON INSERT TO sync_probe.local_table DO INSTEAD
SELECT 1 FROM metadata_sync_parallel.table_1, metadata_sync_parallel.table_2,
              metadata_sync_parallel.table_3, metadata_sync_parallel.table_4;
CREATE VIEW sync_probe.view_on_local_table AS SELECT id FROM sync_probe.local_table;

\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SELECT jsonb_object_agg(kind, digest) = :'digests'::jsonb AS same
FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%');
SELECT count(*) AS rows FROM sync_probe.view_on_local_table;

-- all shell tables were dropped before creating the new ones, each once and in parallel
SELECT (SELECT count(*) FROM sync_probe.old_tables) AS old_tables,
       count(*) > 0 AS created_schemas, max(table_count) AS remaining_tables
FROM sync_probe.remaining_tables;
SELECT count(*) = count(DISTINCT table_name) AS dropped_once,
       count(DISTINCT pid) > 1 AS multiple_connections
FROM sync_probe.dropped_tables;

-- we do not drop too many tables and indexes in a transaction
SELECT max(sum(1 + index_count)) OVER () < 60 AS small_transactions
FROM sync_probe.dropped_tables GROUP BY transaction_id LIMIT 1;

-- To not cause a deadlock, we first dropped the foreign keys and the views between the
-- tables that are dropped over different connections.
SELECT max(view_count) < 15 AS dropped_views, max(foreign_key_count) < 16 AS dropped_foreign_keys
FROM sync_probe.objects_before_drop;

--
-- If a command fails while others are running, we send it once more after the others
-- are finished, no matter what the error is. Try that both while dropping the shell
-- tables, after dropping some of them, and while creating them.
--
UPDATE sync_probe.settings SET failure_count = 1, error_code = '23505', drop_failure_count = 1;
ALTER SEQUENCE sync_probe.attempts RESTART;
ALTER SEQUENCE sync_probe.drop_attempts RESTART;
TRUNCATE sync_probe.dropped_tables;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SELECT last_value AS attempts FROM sync_probe.attempts WHERE is_called;
SELECT last_value AS drop_attempts FROM sync_probe.drop_attempts WHERE is_called;
SELECT last_value > 1 AS committed_before_failure FROM sync_probe.committed_drops WHERE is_called;
SELECT count(*) = count(DISTINCT table_name) AS dropped_once FROM sync_probe.dropped_tables;
SELECT jsonb_object_agg(kind, digest) = :'digests'::jsonb AS same
FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%');

-- If it fails again, we use a single connection. We drop the remaining tables in the first
-- case, and start over in the second one.
UPDATE sync_probe.settings SET failure_count = 2, drop_failure_count = 2;
ALTER SEQUENCE sync_probe.attempts RESTART;
ALTER SEQUENCE sync_probe.drop_attempts RESTART;
TRUNCATE sync_probe.created_tables, sync_probe.dropped_tables;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SELECT last_value AS attempts FROM sync_probe.attempts WHERE is_called;
SELECT last_value AS drop_attempts FROM sync_probe.drop_attempts WHERE is_called;
SELECT count(*) AS connections_that_created_all_tables FROM (
    SELECT FROM sync_probe.created_tables GROUP BY pid
    HAVING count(DISTINCT table_name) =
           (SELECT count(DISTINCT table_name) FROM sync_probe.created_tables)
) connections;
SELECT jsonb_object_agg(kind, digest) = :'digests'::jsonb AS same
FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%');

-- and raise the error if it fails then as well
UPDATE sync_probe.settings SET failure_count = 3, drop_failure_count = 0;
ALTER SEQUENCE sync_probe.attempts RESTART;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\echo :LAST_ERROR_SQLSTATE
\c - - - :worker_2_port
SELECT last_value AS attempts FROM sync_probe.attempts WHERE is_called;

-- but we do not repeat a command that is canceled on the worker
UPDATE sync_probe.settings SET error_code = '57014';
ALTER SEQUENCE sync_probe.attempts RESTART;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\echo :LAST_ERROR_SQLSTATE
\c - - - :worker_2_port
SELECT last_value AS attempts FROM sync_probe.attempts WHERE is_called;

-- fail while dropping the shell tables, so that the next sync starts with only some of them
UPDATE sync_probe.settings SET failure_count = 0, drop_failure_count = 3;
ALTER SEQUENCE sync_probe.drop_attempts RESTART;
TRUNCATE sync_probe.dropped_tables;
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SELECT last_value AS drop_attempts FROM sync_probe.drop_attempts WHERE is_called;

SET citus.enable_ddl_propagation TO OFF;
SET client_min_messages TO WARNING;
CREATE OR REPLACE FUNCTION pg_catalog.worker_drop_shell_table(table_name text) RETURNS void
LANGUAGE c STRICT AS '$libdir/citus', 'worker_drop_shell_table';
DROP SCHEMA sync_probe CASCADE;

-- sync both workers, which also repairs worker 2
\c - - - :master_port
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_all_nodes();
SELECT nodeport = :worker_2_port AS is_worker_2, result AS same
FROM run_command_on_workers(format($$
    SELECT jsonb_object_agg(kind, digest) = %L::jsonb
    FROM metadata_sync_parallel.object_definitions('metadata\_sync\_parallel%%')
$$, :'digests'))
ORDER BY nodeport;

--
-- PostgreSQL does not know which functions a function calls if its body is a string. So,
-- we do not know that we should create called_function before the table. It has a higher
-- creation level than the table because of the domains.
--
CREATE SCHEMA hidden_dependency;
SET search_path TO hidden_dependency;
CREATE DOMAIN domain_1 AS int;
CREATE DOMAIN domain_2 AS domain_1;
CREATE DOMAIN domain_3 AS domain_2;
CREATE FUNCTION called_function() RETURNS domain_3 LANGUAGE sql IMMUTABLE
AS 'SELECT 5::hidden_dependency.domain_3';
CREATE FUNCTION calling_function() RETURNS int LANGUAGE sql IMMUTABLE
AS 'SELECT hidden_dependency.called_function()::int';
CREATE TABLE table_with_generated_column (id int, value int GENERATED ALWAYS AS (calling_function()) STORED);
SELECT create_distributed_table('table_with_generated_column', 'id');

-- With a single connection, we create the objects in the order in which their records are
-- stored, unless they depend on each other. So, make sure that the records of the functions
-- are stored before the ones of the tables.
CLUSTER pg_catalog.pg_dist_object USING pg_dist_object_pkey;

\c - - - :worker_2_port
SET citus.enable_ddl_propagation TO OFF;
DROP FUNCTION hidden_dependency.called_function();
\c - - - :master_port
SET client_min_messages TO ERROR;
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
\c - - - :worker_2_port
SELECT hidden_dependency.calling_function();
SELECT count(*) FROM hidden_dependency.table_with_generated_column;

-- we use fewer connections if citus.max_shared_pool_size does not allow more
\c - - - :master_port
ALTER SYSTEM SET citus.max_shared_pool_size TO 1;
SELECT pg_reload_conf();
SELECT pg_sleep(0.5);
SET citus.metadata_sync_mode TO 'nontransactional';
SET citus.metadata_sync_connections_per_node TO 4;
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
ALTER SYSTEM RESET citus.max_shared_pool_size;
SELECT pg_reload_conf();
SELECT pg_sleep(0.5);

SET client_min_messages TO WARNING;
DROP SCHEMA hidden_dependency CASCADE;
DROP SCHEMA metadata_sync_parallel, metadata_sync_parallel_ext CASCADE;
DROP SCHEMA metadata_sync_parallel_1, metadata_sync_parallel_2, metadata_sync_parallel_3,
            metadata_sync_parallel_4, metadata_sync_parallel_5 CASCADE;
