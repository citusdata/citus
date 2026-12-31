-- Verify that the commands which create shards, inter-shard constraints and
-- truncate triggers on workers do not depend on the search_path of the
-- connection that they are sent over.
\c - - - :worker_1_port
SET search_path TO pg_catalog;
SET citus.enable_ddl_propagation TO off;
CREATE SCHEMA worker_command_search_path;
CREATE TABLE worker_command_search_path.calls(name text);

-- These functions have the same names as the ones in pg_catalog. They record
-- the call and then call the function in pg_catalog.
CREATE FUNCTION worker_command_search_path.worker_apply_shard_ddl_command(bigint, text)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO worker_command_search_path.calls VALUES ('worker_apply_shard_ddl_command without schema');
    SELECT pg_catalog.worker_apply_shard_ddl_command($1, $2);
$$;
CREATE FUNCTION worker_command_search_path.worker_apply_shard_ddl_command(bigint, text, text)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO worker_command_search_path.calls VALUES ('worker_apply_shard_ddl_command with schema');
    SELECT pg_catalog.worker_apply_shard_ddl_command($1, $2, $3);
$$;
CREATE FUNCTION worker_command_search_path.worker_apply_inter_shard_ddl_command(bigint, text, bigint, text, text)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO worker_command_search_path.calls VALUES ('worker_apply_inter_shard_ddl_command');
    SELECT pg_catalog.worker_apply_inter_shard_ddl_command($1, $2, $3, $4, $5);
$$;
CREATE FUNCTION worker_command_search_path.worker_create_truncate_trigger(regclass)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO worker_command_search_path.calls VALUES ('worker_create_truncate_trigger');
    SELECT pg_catalog.worker_create_truncate_trigger($1);
$$;

-- Earlier tests can leave a search_path on the role, which takes precedence over
-- one on the database. Set it for the role in this database, which takes
-- precedence over both.
DO $$
BEGIN
    EXECUTE format('ALTER ROLE %I IN DATABASE %I SET search_path TO worker_command_search_path, pg_catalog',
                   current_user, current_database());
END;
$$;

-- reconnect, so that new connections to the worker are opened
\c - - - :master_port
SET citus.shard_replication_factor TO 1;
SET citus.shard_count TO 4;

SELECT result AS worker_search_path
FROM run_command_on_workers('SHOW search_path')
WHERE nodeport = :worker_1_port;

-- the schema name is only sent for tables outside of the public schema
CREATE TABLE public.worker_command_public(id int PRIMARY KEY);
SELECT create_distributed_table('public.worker_command_public', 'id', colocate_with => 'none');
CREATE SCHEMA worker_command_schema;
CREATE TABLE worker_command_schema.dist(id int);
SELECT create_distributed_table('worker_command_schema.dist', 'id', colocate_with => 'none');

-- a foreign key that exists before the table is distributed is created with an
-- inter-shard command
CREATE TABLE public.worker_command_fkey(id int REFERENCES public.worker_command_public(id));
SELECT create_distributed_table('public.worker_command_fkey', 'id', colocate_with => 'public.worker_command_public');

-- metadata sync creates the truncate triggers again
SET client_min_messages TO WARNING;
SELECT stop_metadata_sync_to_node('localhost', :worker_1_port);
SELECT start_metadata_sync_to_node('localhost', :worker_1_port);

SELECT result AS calls_outside_of_pg_catalog
FROM run_command_on_workers($$
    SELECT coalesce(string_agg(DISTINCT name, ', ' ORDER BY name), 'none')
    FROM worker_command_search_path.calls
$$)
WHERE nodeport = :worker_1_port;

DROP TABLE public.worker_command_fkey, public.worker_command_public;
DROP SCHEMA worker_command_schema CASCADE;

\c - - - :worker_1_port
SET search_path TO pg_catalog;
SET citus.enable_ddl_propagation TO off;
SET client_min_messages TO WARNING;
DO $$
BEGIN
    EXECUTE format('ALTER ROLE %I IN DATABASE %I RESET search_path', current_user, current_database());
END;
$$;
DROP SCHEMA worker_command_search_path CASCADE;
\c - - - :master_port
