--
-- METADATA_SYNC_CREATION_ORDER
--
-- Tests that adding a node creates the objects used by the column defaults, constraints,
-- policies, triggers and extended statistics of a table before creating the table.
--
-- PostgreSQL records, for example, that a policy depends on the table and on the function
-- that it calls. It does not record that the table depends on the function.
--

CREATE SCHEMA metadata_sync_creation_order;
SET search_path TO metadata_sync_creation_order;
SET citus.next_shard_id TO 9450000;
SET citus.shard_count TO 2;
SET citus.shard_replication_factor TO 1;

-- store the current sequence values to restart them before adding the node back
SELECT nextval('pg_catalog.pg_dist_groupid_seq') - 1 AS last_group_id \gset
SELECT nextval('pg_catalog.pg_dist_node_nodeid_seq') - 1 AS last_node_id \gset

SELECT citus_remove_node('localhost', :worker_2_port);

-- create the table first, so that everything it uses is distributed after it
CREATE TABLE documents (id int, body text);
SELECT create_distributed_table('documents', 'id');

CREATE TYPE type_of_default AS ENUM ('draft');
ALTER TABLE documents ALTER COLUMN body SET DEFAULT 'draft'::type_of_default::text;

CREATE FUNCTION function_of_constraint() RETURNS bool LANGUAGE sql STABLE AS 'SELECT true';
ALTER TABLE documents ADD CONSTRAINT documents_check CHECK (function_of_constraint());

CREATE FUNCTION function_of_policy() RETURNS bool LANGUAGE sql STABLE AS 'SELECT true';
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
CREATE POLICY policy_with_function ON documents USING (function_of_policy());

CREATE ROLE metadata_sync_role_of_policy;
CREATE POLICY policy_with_role ON documents TO metadata_sync_role_of_policy USING (id > 0);

CREATE FUNCTION trigger_function() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE FUNCTION function_of_trigger() RETURNS bool LANGUAGE sql STABLE AS 'SELECT true';
SET citus.enable_unsafe_triggers TO on;
CREATE TRIGGER documents_trigger BEFORE INSERT ON documents
FOR EACH ROW WHEN (function_of_trigger()) EXECUTE FUNCTION trigger_function();

CREATE TYPE type_of_statistics AS ENUM ('draft');
CREATE STATISTICS documents_statistics ON (body::type_of_statistics) FROM documents;

-- PostgreSQL creates the array type of an enum together with the enum, and the row type of
-- a table or a view together with the relation
CREATE TYPE type_in_array AS ENUM ('draft');
ALTER TABLE documents ADD CONSTRAINT array_type_check
CHECK (cardinality('{draft}'::type_in_array[]) = 1);
CREATE TABLE table_with_row_type (id int);
SELECT create_distributed_table('table_with_row_type', 'id');
ALTER TABLE documents ADD CONSTRAINT table_row_type_check
CHECK (NULL::table_with_row_type IS NULL);
CREATE VIEW view_with_row_type AS SELECT id FROM table_with_row_type;
ALTER TABLE documents ADD CONSTRAINT view_row_type_check
CHECK (NULL::view_with_row_type IS NULL);

ALTER SEQUENCE pg_catalog.pg_dist_groupid_seq RESTART :last_group_id;
ALTER SEQUENCE pg_catalog.pg_dist_node_nodeid_seq RESTART :last_node_id;
SELECT 1 FROM citus_add_node('localhost', :worker_2_port);

\c - - - :worker_2_port
SET search_path TO metadata_sync_creation_order;
SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'documents'::regclass;
SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'documents'::regclass
ORDER BY conname;
SELECT policyname, roles, qual FROM pg_policies WHERE tablename = 'documents' ORDER BY 1;
SELECT pg_get_triggerdef(oid) FROM pg_trigger
WHERE tgrelid = 'documents'::regclass AND NOT tgisinternal;
SELECT pg_get_statisticsobjdef(oid) FROM pg_statistic_ext WHERE stxrelid = 'documents'::regclass;

\c - - - :master_port
SET client_min_messages TO WARNING;
DROP SCHEMA metadata_sync_creation_order CASCADE;
DROP ROLE metadata_sync_role_of_policy;
