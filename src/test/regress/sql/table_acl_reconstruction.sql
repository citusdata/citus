--
-- TABLE_ACL_RECONSTRUCTION
-- Current-version snapshot APIs are required on every node.
--
SET citus.shard_replication_factor TO 2;
SET citus.shard_count TO 4;
CREATE SCHEMA grant_on_table;
SET search_path TO grant_on_table;
CREATE USER grant_user_0;
CREATE USER grant_user_1;
CREATE USER nogrant_user;
GRANT USAGE ON SCHEMA grant_on_table TO grant_user_0, grant_user_1, nogrant_user;

-- test propagation on columns when distributing the table after GRANT has been executed
CREATE TABLE grant_table_propagated (id int primary key);
GRANT SELECT (id) ON grant_table_propagated TO grant_user_0;
SELECT create_distributed_table('grant_table_propagated', 'id');
SET ROLE grant_user_0;
-- granted:
SELECT id FROM grant_table_propagated;
RESET ROLE;

-- check on coordinator and workers
\set verify_grant_table 'SELECT nodeport, unnest(result::text[]) FROM run_command_on_all_nodes($$SELECT array_agg((relname, relacl) order by 1) FROM pg_class WHERE relname IN (''grant_table_propagated'') $$) join pg_dist_node using (nodeid) ORDER BY 2, 1'

\set verify_grant_attributes 'SELECT nodeport, unnest(coalesce(nullif(result, ''''), ''{}'')::text[]) FROM run_command_on_all_nodes($$SELECT array_agg((attrelid::regclass, attname, attacl) order by 1, 2) FROM pg_attribute WHERE attrelid  IN (''grant_on_table.grant_table_propagated''::regclass) AND attacl IS NOT NULL $$) join pg_dist_node using (nodeid) ORDER BY 2, 1'

:verify_grant_table ;
:verify_grant_attributes ;

-- cleanup
REVOKE SELECT (id) ON grant_table_propagated FROM grant_user_0;

:verify_grant_table ;
:verify_grant_attributes ;

-- prevent useless messages on DROP objects.
SET client_min_messages TO ERROR;
DROP TABLE grant_table_propagated;
RESET client_min_messages;

-- similar test but adding a node after the fact
-- remove one of the worker nodes:
SELECT citus_remove_node('localhost', :worker_2_port);
SET citus.next_shard_id to 2000000;
CREATE TABLE grant_table_propagated_after (id int primary key);
SET citus.shard_replication_factor TO 1;
SELECT create_distributed_table('grant_table_propagated_after', 'id');
SET citus.shard_replication_factor TO 2;
GRANT SELECT (id) ON grant_table_propagated_after TO grant_user_0;
-- add back the worker node
SELECT FROM citus_add_node('localhost', :worker_2_port);

-- granted:
SELECT id FROM grant_table_propagated_after;

-- check on coordinator and workers
\set verify_grant_table 'SELECT nodeport, unnest(result::text[]) FROM run_command_on_all_nodes($$SELECT array_agg((relname, relacl) order by 1) FROM pg_class WHERE relname IN (''grant_table_propagated_after'') $$) join pg_dist_node using (nodeid) ORDER BY 2, 1'

\set verify_grant_attributes 'SELECT nodeport, unnest(coalesce(nullif(result, ''''), ''{}'')::text[]) FROM run_command_on_all_nodes($$SELECT array_agg((attrelid::regclass, attname, attacl) order by 1, 2) FROM pg_attribute WHERE attrelid  IN (''grant_on_table.grant_table_propagated_after''::regclass) AND attacl IS NOT NULL $$) join pg_dist_node using (nodeid) ORDER BY 2, 1'

:verify_grant_table ;
:verify_grant_attributes ;

-- cleanup and test revoke .. cascade/restrict
SET citus.log_remote_commands TO on;
set citus.grep_remote_commands = '%REVOKE%';
REVOKE SELECT (id) ON grant_table_propagated_after FROM grant_user_0 CASCADE;
REVOKE SELECT (id) ON grant_table_propagated_after FROM grant_user_0 RESTRICT;
REVOKE SELECT (id) ON grant_table_propagated_after FROM grant_user_0; -- implicit RESTRICT

RESET citus.grep_remote_commands;
RESET citus.log_remote_commands;

:verify_grant_table ;
:verify_grant_attributes ;

-- prevent useless messages on DROP objects.
SET client_min_messages TO ERROR;
DROP TABLE grant_table_propagated_after;
RESET client_min_messages;

-- Preserve non-owner grantors when rebuilding table and column ACLs.
SET citus.shard_replication_factor TO 1;
CREATE ROLE "grant ""middle";
GRANT USAGE ON SCHEMA grant_on_table TO "grant ""middle";
GRANT CREATE ON SCHEMA grant_on_table TO grant_user_0;

-- Owner-issued ACLs must remain owner-issued when an inheriting member replays them.
SET citus.shard_count TO 2;
SET ROLE grant_user_0;
CREATE TABLE grantor_owner (id int, payload int);
CREATE TABLE grantor_mixed (id int, payload int);
CREATE TABLE grantor_system (id int);
GRANT SELECT ON grantor_owner TO grant_user_1 WITH GRANT OPTION;
GRANT SELECT(payload) ON grantor_owner TO grant_user_1 WITH GRANT OPTION;
GRANT SELECT ON grantor_owner TO nogrant_user, "grant ""middle";
GRANT SELECT(payload) ON grantor_owner TO nogrant_user;
GRANT INSERT, SELECT ON grantor_mixed TO grant_user_1 WITH GRANT OPTION;
GRANT SELECT(payload) ON grantor_mixed TO grant_user_1 WITH GRANT OPTION;
GRANT SELECT(payload) ON grantor_mixed TO nogrant_user;
GRANT SELECT(ctid, xmin) ON grantor_system TO grant_user_1 WITH GRANT OPTION;
RESET ROLE;
SET ROLE grant_user_1;
GRANT INSERT ON grantor_mixed TO nogrant_user;
GRANT SELECT(ctid, xmin) ON grantor_system TO nogrant_user;
RESET ROLE;
GRANT grant_user_0 TO grant_user_1;

SELECT format($query$
    SELECT c.relacl::text = %L AND a.attacl::text = %L
    FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE c.oid = 'grant_on_table.grantor_owner'::regclass AND a.attname = 'payload'
$query$, c.relacl::text, a.attacl::text) AS verify_owner_acl
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.oid = 'grantor_owner'::regclass AND a.attname = 'payload' \gset
SELECT format($query$
    SELECT c.relacl::text = %L AND a.attacl::text = %L
    FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE c.oid = 'grant_on_table.grantor_mixed'::regclass AND a.attname = 'payload'
$query$, c.relacl::text, a.attacl::text) AS verify_mixed_acl
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.oid = 'grantor_mixed'::regclass AND a.attname = 'payload' \gset
SELECT format($query$
    SELECT count(*) = 2 AND jsonb_object_agg(attname, attacl::text) = %L::jsonb
    FROM pg_attribute
    WHERE attrelid = 'grant_on_table.grantor_system'::regclass
      AND attname IN ('ctid', 'xmin')
$query$, jsonb_object_agg(attname, attacl::text)) AS verify_system_acl
FROM pg_attribute WHERE attrelid = 'grantor_system'::regclass
AND attname IN ('ctid', 'xmin') \gset

SET ROLE grant_user_1;
SELECT create_distributed_table('grantor_owner', 'id', colocate_with => 'none');
SELECT create_distributed_table('grantor_mixed', 'id', colocate_with => 'none');
SELECT create_distributed_table('grantor_system', 'id', colocate_with => 'none');
RESET ROLE;
SELECT bool_and(success AND result = 't') AS owner_shell_acls
FROM run_command_on_all_nodes(:'verify_owner_acl');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS owner_shard_acls
FROM run_command_on_placements('grantor_owner',
    replace(:'verify_owner_acl', 'grant_on_table.grantor_owner', '%s'));
SELECT bool_and(success AND result = 't') AS mixed_shell_acls
FROM run_command_on_all_nodes(:'verify_mixed_acl');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS mixed_shard_acls
FROM run_command_on_placements('grantor_mixed',
    replace(:'verify_mixed_acl', 'grant_on_table.grantor_mixed', '%s'));
SELECT bool_and(success AND result = 't') AS system_shell_acls
FROM run_command_on_all_nodes(:'verify_system_acl');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS system_shard_acls
FROM run_command_on_placements('grantor_system',
    replace(:'verify_system_acl', 'grant_on_table.grantor_system', '%s'));

REVOKE grant_user_0 FROM grant_user_1;
SET ROLE grant_user_0;
REVOKE SELECT ON grantor_owner FROM nogrant_user;
REVOKE SELECT(payload) ON grantor_owner FROM nogrant_user;
REVOKE SELECT(payload) ON grantor_mixed FROM nogrant_user;
REVOKE GRANT OPTION FOR SELECT ON grantor_owner FROM grant_user_1 CASCADE;
REVOKE GRANT OPTION FOR SELECT(ctid, xmin) ON grantor_system FROM grant_user_1 CASCADE;
RESET ROLE;
SELECT $query$
    SELECT NOT has_table_privilege('nogrant_user', 'grant_on_table.grantor_owner', 'SELECT')
       AND NOT has_column_privilege('nogrant_user', 'grant_on_table.grantor_owner', 'payload', 'SELECT')
       AND has_table_privilege('"grant ""middle"'::regrole, 'grant_on_table.grantor_owner', 'SELECT')
$query$ AS verify_owner_revoke \gset
SELECT $query$
    SELECT NOT has_column_privilege('nogrant_user', 'grant_on_table.grantor_mixed', 'payload', 'SELECT')
       AND has_table_privilege('nogrant_user', 'grant_on_table.grantor_mixed', 'INSERT')
$query$ AS verify_mixed_revoke \gset
SELECT $query$
    SELECT NOT has_column_privilege('nogrant_user', 'grant_on_table.grantor_system', 'ctid', 'SELECT')
       AND NOT has_column_privilege('nogrant_user', 'grant_on_table.grantor_system', 'xmin', 'SELECT')
$query$ AS verify_system_revoke \gset
SELECT bool_and(success AND result = 't') AS owner_shell_revoke
FROM run_command_on_all_nodes(:'verify_owner_revoke');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS owner_shard_revoke
FROM run_command_on_placements('grantor_owner',
    replace(:'verify_owner_revoke', 'grant_on_table.grantor_owner', '%1$s'));
SELECT bool_and(success AND result = 't') AS mixed_shell_revoke
FROM run_command_on_all_nodes(:'verify_mixed_revoke');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS mixed_shard_revoke
FROM run_command_on_placements('grantor_mixed',
    replace(:'verify_mixed_revoke', 'grant_on_table.grantor_mixed', '%1$s'));
SELECT bool_and(success AND result = 't') AS system_shell_revoke
FROM run_command_on_all_nodes(:'verify_system_revoke');
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS system_shard_revoke
FROM run_command_on_placements('grantor_system',
    replace(:'verify_system_revoke', 'grant_on_table.grantor_system', '%1$s'));
DROP TABLE grantor_owner, grantor_mixed, grantor_system;
-- End grantor-selection and system-column reconstruction cases.

CREATE TABLE grantor_table (id int PRIMARY KEY, payload int);
ALTER TABLE grantor_table OWNER TO grant_user_0;
SET ROLE grant_user_0;
GRANT SELECT ON grantor_table TO "grant ""middle" WITH GRANT OPTION;
GRANT UPDATE (payload) ON grantor_table TO "grant ""middle" WITH GRANT OPTION;
RESET ROLE;
SET ROLE "grant ""middle";
GRANT SELECT ON grantor_table TO grant_user_1 WITH GRANT OPTION;
GRANT UPDATE (payload) ON grantor_table TO PUBLIC;
RESET ROLE;
SET ROLE grant_user_1;
GRANT SELECT ON grantor_table TO nogrant_user;
RESET ROLE;
-- Losing schema access does not invalidate grants already issued by this role.
REVOKE USAGE ON SCHEMA grant_on_table FROM "grant ""middle";
SET ROLE grant_user_1;
SELECT count(*) FROM grantor_table;
RESET ROLE;
SET ROLE grant_user_0;
SELECT create_distributed_table('grantor_table', 'id');
SELECT current_user;
RESET ROLE;

\set verify_grantor_table 'SELECT nodeport, result FROM run_command_on_all_nodes($$SELECT array_agg((a.grantee::regrole::text, a.grantor::regrole::text, a.privilege_type, a.is_grantable) ORDER BY a.grantee::regrole::text, a.privilege_type)::text FROM pg_class c, aclexplode(c.relacl) a WHERE c.oid = ''grant_on_table.grantor_table''::regclass AND a.grantee <> c.relowner$$) JOIN pg_dist_node USING (nodeid) ORDER BY nodeport'
\set verify_grantor_column 'SELECT nodeport, result FROM run_command_on_all_nodes($$SELECT attacl::text FROM pg_attribute WHERE attrelid = ''grant_on_table.grantor_table''::regclass AND attname = ''payload''$$) JOIN pg_dist_node USING (nodeid) ORDER BY nodeport'
\set verify_grantor_shards 'SELECT DISTINCT success, result FROM run_command_on_placements(''grantor_table'', $$SELECT count(*) = 1 AND bool_and(grantor = ''"grant ""middle"''::regrole) FROM pg_class c, aclexplode(c.relacl) a WHERE c.oid = ''%s''::regclass AND a.grantee = ''grant_user_1''::regrole$$) ORDER BY success, result'

:verify_grantor_table;
:verify_grantor_column;
:verify_grantor_shards;

-- Later superuser status must not reattribute historical grants to the owner.
ALTER ROLE "grant ""middle" SUPERUSER;
-- A shard move also replays ACLs as the non-superuser table owner.
SELECT s.shardid AS grantor_shard_id, n.nodeport AS grantor_source_port,
       CASE WHEN n.nodeport = :worker_1_port THEN :worker_2_port
            ELSE :worker_1_port END AS grantor_target_port
FROM pg_dist_shard s JOIN pg_dist_placement p USING (shardid)
JOIN pg_dist_node n USING (groupid)
WHERE s.logicalrelid = 'grantor_table'::regclass
ORDER BY s.shardid LIMIT 1 \gset

-- Fail after shard creation and ACL replay succeed, when the worker commits.
SELECT bool_and(success) AS commit_failure_installed
FROM run_command_on_workers($setup$
    SET LOCAL citus.enable_ddl_propagation TO off;
    CREATE TABLE grant_on_table.ddl_commit_queue (id int);
    GRANT INSERT ON grant_on_table.ddl_commit_queue TO grant_user_0;
    CREATE FUNCTION grant_on_table.fail_shard_ddl_commit() RETURNS trigger
    LANGUAGE plpgsql AS $body$
    BEGIN
        RAISE EXCEPTION 'injected shard DDL commit failure';
    END;
    $body$;
    CREATE CONSTRAINT TRIGGER fail_shard_ddl_commit
    AFTER INSERT ON grant_on_table.ddl_commit_queue
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION grant_on_table.fail_shard_ddl_commit();
    CREATE FUNCTION grant_on_table.queue_shard_ddl_commit_failure() RETURNS event_trigger
    LANGUAGE plpgsql AS $body$
    BEGIN
        IF EXISTS (SELECT FROM pg_event_trigger_ddl_commands()
                   WHERE command_tag = 'CREATE TABLE'
                     AND object_identity LIKE 'grant_on_table.grantor_table_%') THEN
            INSERT INTO grant_on_table.ddl_commit_queue VALUES (1);
        END IF;
    END;
    $body$;
    CREATE EVENT TRIGGER queue_shard_ddl_commit_failure ON ddl_command_end
    WHEN TAG IN ('CREATE TABLE')
    EXECUTE FUNCTION grant_on_table.queue_shard_ddl_commit_failure();
$setup$);
SET ROLE grant_user_0;
INSERT INTO grantor_table VALUES (1, 42);
SET client_min_messages TO ERROR;
SELECT citus_move_shard_placement(:grantor_shard_id, 'localhost', :grantor_source_port,
                                 'localhost', :grantor_target_port, 'block_writes');
RESET client_min_messages;
SELECT count(*) = 1 AND min(payload) = 42 AS failed_move_preserves_data FROM grantor_table;
RESET ROLE;
SELECT count(*) = 1 AND bool_and(n.nodeport = :grantor_source_port) AS source_placement_retained
FROM pg_dist_placement p JOIN pg_dist_node n USING (groupid)
WHERE p.shardid = :grantor_shard_id;
SELECT count(*) = 2 AND bool_and(success AND result = '0') AS target_creation_rolled_back
FROM run_command_on_workers(format($query$
    SELECT count(*) FROM pg_class
    WHERE oid = to_regclass('grant_on_table.grantor_table_%s')
      AND current_setting('port')::int = %s
$query$, :grantor_shard_id, :grantor_target_port));

-- Split creation must also stop at the failed commit, before copying any data.
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;
SELECT ((shardminvalue::bigint + shardmaxvalue::bigint) / 2)::text AS grantor_split_point,
       (SELECT nodeid FROM pg_dist_node WHERE nodeport = :grantor_source_port) AS grantor_source_node,
       (SELECT nodeid FROM pg_dist_node WHERE nodeport = :grantor_target_port) AS grantor_target_node
FROM pg_dist_shard WHERE shardid = :grantor_shard_id \gset
SET ROLE grant_user_0;
SET client_min_messages TO ERROR;
SELECT citus_split_shard_by_split_points(
    :grantor_shard_id, ARRAY[:'grantor_split_point'],
    ARRAY[:grantor_source_node, :grantor_target_node], 'block_writes');
RESET client_min_messages;
SELECT count(*) = 1 AND min(payload) = 42 AS failed_split_preserves_data FROM grantor_table;
RESET ROLE;
SELECT count(*) = 2 AS original_shards_registered
FROM pg_dist_shard WHERE logicalrelid = 'grantor_table'::regclass;
SELECT count(*) = 1 AND bool_and(n.nodeport = :grantor_source_port) AS split_source_placement_retained
FROM pg_dist_placement p JOIN pg_dist_node n USING (groupid)
WHERE p.shardid = :grantor_shard_id;
SELECT count(*) = 2 AND bool_and(success) AND sum(result::int) = 2 AS split_creation_rolled_back
FROM run_command_on_workers($query$
    SELECT count(*) FROM pg_class
    WHERE relnamespace = 'grant_on_table'::regnamespace
      AND relkind = 'r'
      AND relname LIKE 'grantor_table_%'
$query$);
SELECT bool_and(success) AS commit_failure_removed
FROM run_command_on_workers($cleanup$
    SET LOCAL citus.enable_ddl_propagation TO off;
    DROP EVENT TRIGGER queue_shard_ddl_commit_failure;
    DROP FUNCTION grant_on_table.queue_shard_ddl_commit_failure();
    DROP TABLE grant_on_table.ddl_commit_queue;
    DROP FUNCTION grant_on_table.fail_shard_ddl_commit();
$cleanup$);
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;

SET ROLE grant_user_0;
SELECT citus_move_shard_placement(:grantor_shard_id, 'localhost', :grantor_source_port,
                                 'localhost', :grantor_target_port, 'block_writes');
SELECT current_user;
RESET ROLE;
:verify_grantor_shards;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_table', $$
    SELECT count(*) = 1 AND bool_and(a.grantor = '"grant ""middle"'::regrole)
    FROM pg_attribute c, aclexplode(c.attacl) a
    WHERE c.attrelid = '%s'::regclass AND c.attname = 'payload' AND a.grantee = 0
$$) ORDER BY success, result;

-- Rebuild the shell table on a worker that joins after the grants.
SELECT stop_metadata_sync_to_node('localhost', :worker_2_port);
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
:verify_grantor_table;
:verify_grantor_column;
SELECT nodeport, result FROM run_command_on_all_nodes($$
    SELECT count(*) = 1 FROM pg_shdepend
    WHERE classid = 'pg_class'::regclass
      AND objid = 'grant_on_table.grantor_table'::regclass
      AND objsubid = 2 AND refobjid = '"grant ""middle"'::regrole AND deptype = 'a'
$$) JOIN pg_dist_node USING (nodeid) ORDER BY nodeport;

-- Ordinary direct calls are rejected, including calls by the table owner.
SET ROLE grant_user_0;
SELECT citus_internal.worker_apply_table_acl('grantor_table',
    (SELECT relacl FROM pg_class WHERE oid = 'grantor_table'::regclass));
RESET ROLE;
-- Spoofing an internal connection cannot authorize a supplied ACL.
SET application_name TO 'citus_internal gpid=10000000001';
SET ROLE grant_user_0;
SELECT citus_internal.worker_apply_table_acl('grantor_table', '{}');
SELECT citus_internal.worker_publish_table_acl(
    1, '00000000-0000-0000-0000-000000000000', pg_backend_pid(), '{}');
RESET ROLE;
RESET application_name;
-- Privileged snapshots are still validated.
SELECT citus_internal.worker_apply_table_acl('grantor_table', NULL);
SELECT citus_internal.worker_apply_table_acl('grantor_table', ARRAY[NULL]::aclitem[]);
SELECT citus_internal.worker_apply_table_acl('grantor_table',
    ARRAY[makeaclitem(0, 'grant_user_0'::regrole, 'SELECT', true)]);
SELECT citus_internal.worker_apply_table_acl('grantor_table',
    ARRAY[makeaclitem(0, 'grant_user_0'::regrole, 'USAGE', false)]);
SELECT citus_internal.worker_apply_table_acl('grantor_table',
    array_fill(makeaclitem(0, 'grant_user_0'::regrole, 'SELECT', false), ARRAY[2]));
-- Nonadjacent duplicate pairs are invalid even with different privileges.
SELECT citus_internal.worker_apply_table_acl('grantor_table', ARRAY[
    makeaclitem('grant_user_1'::regrole, 'grant_user_0'::regrole, 'SELECT', false),
    makeaclitem('nogrant_user'::regrole, 'grant_user_0'::regrole, 'SELECT', false),
    makeaclitem('grant_user_1'::regrole, 'grant_user_0'::regrole, 'UPDATE', false)]);
SELECT citus_internal.worker_apply_table_acl('grantor_table', '{}', 'missing');
-- Distinct pairs may share a grantee or grantor and must keep their input order.
SELECT ARRAY[
    makeaclitem('grant_user_1'::regrole, 'grant_user_0'::regrole, 'SELECT', false),
    makeaclitem('nogrant_user'::regrole, 'grant_user_0'::regrole, 'INSERT', false),
    makeaclitem('grant_user_1'::regrole, '"grant ""middle"'::regrole, 'UPDATE', false)
] AS distinct_acl \gset
BEGIN;
SELECT citus_internal.worker_apply_table_acl('grantor_table', :'distinct_acl'::aclitem[]);
SELECT relacl = :'distinct_acl'::aclitem[] AS distinct_pairs_preserve_order
FROM pg_class WHERE oid = 'grantor_table'::regclass;
ROLLBACK;
SET ROLE grant_user_1;
SELECT citus_internal.worker_apply_table_acl('grantor_table', '{}');
SELECT current_user;
RESET ROLE;
SET citus.enable_ddl_propagation TO off;
CREATE FUNCTION reject_replayed_grant() RETURNS event_trigger
LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'unexpected GRANT event trigger'; END$$;
CREATE EVENT TRIGGER reject_replayed_grant ON ddl_command_start
WHEN TAG IN ('GRANT') EXECUTE FUNCTION reject_replayed_grant();
SET ROLE grant_user_0;
BEGIN;
-- A large declared snapshot must not allocate its payload before approval.
SAVEPOINT large_unapproved;
SELECT receiver_pid = pg_backend_pid() AS server_pid
FROM citus_internal.worker_prepare_table_acl('grantor_table', NULL, 0, 268435456);
ROLLBACK TO large_unapproved;
-- Releasing the preparing savepoint must preserve the request in its parent.
SAVEPOINT release_acl_test;
SAVEPOINT prepare_acl;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
RELEASE SAVEPOINT prepare_acl;
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SET ROLE grant_user_0;
SELECT citus_internal.worker_consume_table_acl();
SELECT attacl IS NULL AS released_request_applied FROM pg_attribute
WHERE attrelid = 'grantor_table'::regclass AND attname = 'payload';
ROLLBACK TO release_acl_test;
RELEASE SAVEPOINT release_acl_test;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
SAVEPOINT pending_acl;
SELECT citus_internal.worker_consume_table_acl();
ROLLBACK TO pending_acl;
RESET ROLE;
-- An approval is bound to the receiving backend and cannot be overwritten.
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid() + 1, '{}');
ROLLBACK TO pending_acl;
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SAVEPOINT approved_acl;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
ROLLBACK TO approved_acl;
SET ROLE grant_user_0;
SAVEPOINT consume_acl;
-- Consumption executes no GRANT or tenant event trigger.
SELECT citus_internal.worker_consume_table_acl();
SELECT attacl IS NULL FROM pg_attribute
WHERE attrelid = 'grantor_table'::regclass AND attname = 'payload';
SELECT count(*) FROM pg_shdepend
WHERE classid = 'pg_class'::regclass AND objid = 'grantor_table'::regclass
  AND objsubid = 2 AND deptype = 'a';
ROLLBACK TO consume_acl;
-- Rolling back the catalog change must not revive its consumed authorization.
SELECT citus_internal.worker_consume_table_acl();
ROLLBACK TO consume_acl;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
ROLLBACK TO consume_acl;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
ROLLBACK;
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
DROP EVENT TRIGGER reject_replayed_grant;

-- Approved requests must expire at transaction end without being consumed.
-- Probe the old ticket first: an intervening transaction could hide missed cleanup.
BEGIN;
SET LOCAL ROLE grant_user_0;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
COMMIT;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SET ROLE grant_user_0;
SELECT citus_internal.worker_consume_table_acl();
BEGIN;
SELECT receiver_pid = pg_backend_pid() AS fresh_after_commit
FROM citus_internal.worker_prepare_table_acl('grantor_table', 'payload', 0, 2);
ROLLBACK;
RESET ROLE;

BEGIN;
SET LOCAL ROLE grant_user_0;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
ROLLBACK;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SET ROLE grant_user_0;
SELECT citus_internal.worker_consume_table_acl();
BEGIN;
SELECT receiver_pid = pg_backend_pid() AS fresh_after_abort
FROM citus_internal.worker_prepare_table_acl('grantor_table', 'payload', 0, 2);
ROLLBACK;
RESET ROLE;

BEGIN;
SET LOCAL ROLE grant_user_0;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'grantor_table', 'payload', 0, 2) \gset
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
PREPARE TRANSACTION 'table_acl_unconsumed';
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SET ROLE grant_user_0;
SELECT citus_internal.worker_consume_table_acl();
BEGIN;
SELECT receiver_pid = pg_backend_pid() AS fresh_after_prepare
FROM citus_internal.worker_prepare_table_acl('grantor_table', 'payload', 0, 2);
ROLLBACK;
RESET ROLE;
ROLLBACK PREPARED 'table_acl_unconsumed';

SET ROLE grant_user_0;
BEGIN READ ONLY;
SELECT * FROM citus_internal.worker_prepare_table_acl('grantor_table', NULL, 0, 2);
ROLLBACK;
RESET ROLE;
SET citus.enable_ddl_propagation TO on;

-- Cascading revocation must follow the same grant chain on every node.
ALTER ROLE "grant ""middle" NOSUPERUSER;
SET ROLE grant_user_0;
REVOKE GRANT OPTION FOR SELECT ON grantor_table FROM "grant ""middle" CASCADE;
REVOKE GRANT OPTION FOR UPDATE (payload) ON grantor_table FROM "grant ""middle" CASCADE;
RESET ROLE;
:verify_grantor_table;
:verify_grantor_column;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_table', $$
    SELECT count(*) FROM pg_class c, aclexplode(c.relacl) a
    WHERE c.oid = '%s'::regclass AND a.grantee = 'grant_user_1'::regrole
$$) ORDER BY success, result;

-- A surviving grant can depend on an ACL entry stored later in the array.
GRANT USAGE ON SCHEMA grant_on_table TO "grant ""middle";
SET ROLE grant_user_0;
CREATE TABLE grantor_chain (id int);
GRANT SELECT ON grantor_chain TO "grant ""middle", grant_user_1 WITH GRANT OPTION;
RESET ROLE;
SET ROLE "grant ""middle";
GRANT SELECT ON grantor_chain TO nogrant_user;
RESET ROLE;
SET ROLE grant_user_1;
GRANT SELECT ON grantor_chain TO "grant ""middle" WITH GRANT OPTION;
RESET ROLE;
SET ROLE grant_user_0;
REVOKE SELECT ON grantor_chain FROM "grant ""middle" CASCADE;
SELECT create_distributed_table('grantor_chain', 'id');
RESET ROLE;
-- Historical grants can even outlive their grantor's recorded grant option.
ALTER ROLE grant_user_1 SUPERUSER;
SET ROLE grant_user_0;
REVOKE GRANT OPTION FOR SELECT ON grantor_chain FROM grant_user_1 CASCADE;
RESET ROLE;
ALTER ROLE grant_user_1 NOSUPERUSER;
SELECT stop_metadata_sync_to_node('localhost', :worker_2_port);
SELECT start_metadata_sync_to_node('localhost', :worker_2_port);
SELECT nodeport, result FROM run_command_on_all_nodes($$
    SELECT count(*) = 1 AND bool_and(a.grantor = '"grant ""middle"'::regrole)
    FROM pg_class c, aclexplode(c.relacl) a
    WHERE c.oid = 'grant_on_table.grantor_chain'::regclass
      AND a.grantee = 'nogrant_user'::regrole
$$) JOIN pg_dist_node USING (nodeid) ORDER BY nodeport;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_chain', $$
    SELECT count(*) = 1 AND bool_and(a.grantor = '"grant ""middle"'::regrole)
    FROM pg_class c, aclexplode(c.relacl) a
    WHERE c.oid = '%s'::regclass AND a.grantee = 'nogrant_user'::regrole
$$) ORDER BY success, result;

-- The caller can be a historical grantor who later inherited the owning role.
ALTER ROLE "grant ""middle" LOGIN;
CREATE TABLE grantor_actor (id int PRIMARY KEY, payload int);
ALTER TABLE grantor_actor OWNER TO grant_user_0;
INSERT INTO grantor_actor VALUES (1, 10);
SET ROLE grant_user_0;
GRANT SELECT ON grantor_actor TO "grant ""middle" WITH GRANT OPTION;
GRANT UPDATE (payload) ON grantor_actor TO "grant ""middle" WITH GRANT OPTION;
RESET ROLE;
SET ROLE "grant ""middle";
GRANT SELECT ON grantor_actor TO grant_user_1;
GRANT UPDATE (payload) ON grantor_actor TO grant_user_1;
RESET ROLE;
GRANT grant_user_0 TO "grant ""middle";
SELECT format($query$
    SELECT c.relacl::text = %L AND a.attacl::text = %L AS acl_preserved
    FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE c.oid = 'grant_on_table.grantor_actor'::regclass AND a.attname = 'payload'
$query$, c.relacl::text, a.attacl::text) AS verify_actor_acl
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.oid = 'grantor_actor'::regclass AND a.attname = 'payload' \gset

-- Local shell reconstruction also needs to allow internal ACL restoration.
SET ROLE "grant ""middle";
SELECT citus_add_local_table_to_metadata('grantor_actor');
:verify_actor_acl;
SELECT undistribute_table('grantor_actor');
:verify_actor_acl;
SELECT create_distributed_table('grantor_actor', 'id', colocate_with => 'none');
RESET ROLE;
SELECT nodeport, result FROM run_command_on_all_nodes(:'verify_actor_acl')
JOIN pg_dist_node USING (nodeid) ORDER BY nodeport;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_actor',
    replace(:'verify_actor_acl', 'grant_on_table.grantor_actor', '%s'))
ORDER BY success, result;

-- Conversion must apply snapshots to the replacement, not the original table.
SET ROLE "grant ""middle";
SELECT alter_distributed_table('grantor_actor', shard_count => 3,
                               colocate_with => 'none');
RESET ROLE;
SELECT nodeport, result FROM run_command_on_all_nodes(:'verify_actor_acl')
JOIN pg_dist_node USING (nodeid) ORDER BY nodeport;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_actor',
    replace(:'verify_actor_acl', 'grant_on_table.grantor_actor', '%s'))
ORDER BY success, result;

-- Failed or successful local reconstruction must not authorize SQL ACL setters.
REVOKE CREATE ON SCHEMA grant_on_table FROM grant_user_0;
SET ROLE "grant ""middle";
SELECT undistribute_table('grantor_actor');
SELECT citus_internal.worker_apply_table_acl('grantor_actor', '{}');
RESET ROLE;
GRANT CREATE ON SCHEMA grant_on_table TO grant_user_0;
-- Coordinator-local conversion must not require EXECUTE on a worker DDL helper.
SET citus.enable_ddl_propagation TO off;
REVOKE EXECUTE ON FUNCTION pg_catalog.worker_apply_shard_ddl_command(bigint, text, text) FROM PUBLIC;
SET citus.enable_ddl_propagation TO on;
SET ROLE "grant ""middle";
SELECT undistribute_table('grantor_actor');
:verify_actor_acl;
TABLE grantor_actor;
SELECT citus_internal.worker_apply_table_acl('grantor_actor', '{}');
RESET ROLE;
SET citus.enable_ddl_propagation TO off;
GRANT EXECUTE ON FUNCTION pg_catalog.worker_apply_shard_ddl_command(bigint, text, text) TO PUBLIC;
SET citus.enable_ddl_propagation TO on;
SET ROLE "grant ""middle";
SELECT create_distributed_table('grantor_actor', 'id', colocate_with => 'none');
RESET ROLE;
REVOKE grant_user_0 FROM "grant ""middle";
SET ROLE grant_user_0;
REVOKE GRANT OPTION FOR SELECT ON grantor_actor FROM "grant ""middle" CASCADE;
REVOKE GRANT OPTION FOR UPDATE (payload) ON grantor_actor FROM "grant ""middle" CASCADE;
RESET ROLE;
SELECT $query$
    SELECT count(*) = 0 AS downstream_grants_removed
    FROM (
        SELECT acl.grantee FROM pg_class c, aclexplode(c.relacl) acl
        WHERE c.oid = 'grant_on_table.grantor_actor'::regclass
        UNION ALL
        SELECT acl.grantee FROM pg_attribute a, aclexplode(a.attacl) acl
        WHERE a.attrelid = 'grant_on_table.grantor_actor'::regclass
    ) grants WHERE grantee = 'grant_user_1'::regrole
$query$ AS verify_actor_revoke \gset
SELECT nodeport, result FROM run_command_on_all_nodes(:'verify_actor_revoke')
JOIN pg_dist_node USING (nodeid) ORDER BY nodeport;
SELECT DISTINCT success, result FROM run_command_on_placements('grantor_actor',
    replace(:'verify_actor_revoke', 'grant_on_table.grantor_actor', '%1$s'))
ORDER BY success, result;

-- A real non-superuser can distribute uncommitted tables and grants.
SELECT current_user AS original_user \gset
GRANT grant_user_1 TO grant_user_0;
-- Effective superuser rights alone do not authorize a tenant's session.
SET citus.enable_ddl_propagation TO off;
CREATE FUNCTION publish_acl_as_definer() RETURNS void
LANGUAGE SQL SECURITY DEFINER SET search_path TO pg_catalog AS $$
    SELECT citus_internal.worker_publish_table_acl(
        1, '00000000-0000-0000-0000-000000000000', pg_backend_pid(), '{}')
$$;
SET citus.enable_ddl_propagation TO on;
\c - grant_user_0 - :master_port
SET search_path TO grant_on_table;
SELECT publish_acl_as_definer();
SET citus.shard_count TO 4;
SET citus.shard_replication_factor TO 1;
BEGIN;
CREATE TABLE grantor_uncommitted (id int PRIMARY KEY, payload int);
INSERT INTO grantor_uncommitted VALUES (1, 42);
GRANT SELECT ON grantor_uncommitted TO grant_user_1 WITH GRANT OPTION;
GRANT UPDATE(payload) ON grantor_uncommitted TO grant_user_1 WITH GRANT OPTION;
SET ROLE grant_user_1;
GRANT SELECT ON grantor_uncommitted TO nogrant_user;
GRANT UPDATE(payload) ON grantor_uncommitted TO PUBLIC;
RESET ROLE;
SELECT format($query$
    SELECT c.relacl::text = %L AND a.attacl::text = %L
    FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE c.oid = 'grant_on_table.grantor_uncommitted'::regclass AND a.attname = 'payload'
$query$, c.relacl::text, a.attacl::text) AS verify_uncommitted_acl
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.oid = 'grantor_uncommitted'::regclass AND a.attname = 'payload' \gset
SELECT create_distributed_table('grantor_uncommitted', 'id', colocate_with => 'none');
SELECT count(*) = 1 AND min(payload) = 42 AS data_preserved FROM grantor_uncommitted;
COMMIT;
BEGIN;
CREATE TABLE grantor_rollback (id int);
GRANT SELECT ON grantor_rollback TO grant_user_1 WITH GRANT OPTION;
SET ROLE grant_user_1;
GRANT SELECT ON grantor_rollback TO nogrant_user;
RESET ROLE;
SELECT create_distributed_table('grantor_rollback', 'id', colocate_with => 'none');
ROLLBACK;
\c - :original_user - :master_port
SET search_path TO grant_on_table;
SELECT bool_and(success AND result = 't') AS shell_acls_preserved
FROM run_command_on_all_nodes(:'verify_uncommitted_acl');
SELECT count(*) = 4 AND bool_and(success AND result = 't') AS shard_acls_preserved
FROM run_command_on_placements('grantor_uncommitted',
    replace(:'verify_uncommitted_acl', 'grant_on_table.grantor_uncommitted', '%s'));
SELECT bool_and(success AND result = 't') AS all_copies_rolled_back
FROM run_command_on_all_nodes($query$
    SELECT NOT EXISTS (SELECT FROM pg_class
                      WHERE relnamespace = 'grant_on_table'::regnamespace
                        AND relname LIKE 'grantor_rollback%')
$query$);
REVOKE grant_user_1 FROM grant_user_0;
DROP TABLE grantor_uncommitted;

SET client_min_messages TO ERROR;
DROP TABLE grantor_table, grantor_chain, grantor_actor;
CALL citus_cleanup_orphaned_resources();
DROP OWNED BY "grant ""middle";
DROP ROLE "grant ""middle";
RESET client_min_messages;

-- Public exports remain replayable by the actual owner without privileged APIs.
GRANT CREATE ON SCHEMA grant_on_table TO grant_user_0;
SET ROLE grant_user_0;
CREATE TABLE exported_acl (id int, payload int);
GRANT SELECT ON exported_acl TO grant_user_1 WITH GRANT OPTION;
GRANT UPDATE(payload), SELECT(ctid, xmin) ON exported_acl TO nogrant_user;
GRANT INSERT ON exported_acl TO PUBLIC;
REVOKE DELETE ON exported_acl FROM grant_user_0;
CREATE TEMP TABLE exported_commands AS
SELECT ddl, ordinal FROM master_get_table_ddl_events('exported_acl')
WITH ORDINALITY AS events(ddl, ordinal);
CREATE TEMP TABLE exported_acls AS
SELECT relacl::text AS table_acl,
       (SELECT jsonb_object_agg(attname, attacl::text) FROM pg_attribute
        WHERE attrelid = 'exported_acl'::regclass AND attacl IS NOT NULL) AS column_acls
FROM pg_class WHERE oid = 'exported_acl'::regclass;
DROP TABLE exported_acl;
SELECT ddl FROM exported_commands ORDER BY ordinal \gexec
SELECT relacl::text = table_acl AS table_acl_preserved,
       (SELECT jsonb_object_agg(attname, attacl::text) FROM pg_attribute
        WHERE attrelid = 'exported_acl'::regclass AND attacl IS NOT NULL)
           = column_acls AS column_acls_preserved
FROM pg_class, exported_acls WHERE oid = 'exported_acl'::regclass;
REVOKE SELECT ON exported_acl FROM grant_user_1;
SELECT NOT has_table_privilege('grant_user_1', 'exported_acl', 'SELECT') AS reader_revoked;
DROP TABLE exported_acl, exported_commands, exported_acls;

-- Explicitly empty ACLs export only revocations and remain empty after replay.
CREATE TABLE exported_empty_acl (id int);
REVOKE ALL ON exported_empty_acl FROM PUBLIC, grant_user_0;
CREATE TEMP TABLE exported_empty_commands AS
SELECT ddl, ordinal FROM master_get_table_ddl_events('exported_empty_acl')
WITH ORDINALITY AS events(ddl, ordinal);
SELECT count(*) FILTER (WHERE ddl LIKE 'REVOKE ALL ON %') = 1
       AND count(*) FILTER (WHERE ddl LIKE 'GRANT %' OR ddl LIKE 'DO %') = 0
           AS only_revoke_exported
FROM exported_empty_commands;
DROP TABLE exported_empty_acl;
SELECT ddl FROM exported_empty_commands ORDER BY ordinal \gexec
SELECT relacl IS NOT NULL AND relacl::text = '{}' AS empty_acl_preserved
FROM pg_class WHERE oid = 'exported_empty_acl'::regclass;
DROP TABLE exported_empty_acl, exported_empty_commands;
RESET ROLE;

-- Shard creation and COPY must see the owner's uncommitted type on both workers.
SET citus.shard_replication_factor TO 2;
SET ROLE grant_user_0;
BEGIN;
CREATE TYPE append_state AS ENUM ('ready');
CREATE TABLE append_dependency (id int, state append_state);
SELECT create_distributed_table('append_dependency', 'id', 'append');
GRANT SELECT(state) ON append_dependency TO grant_user_1;
SELECT master_create_empty_shard('append_dependency') AS append_shard \gset
COPY append_dependency FROM STDIN WITH (append_to_shard :append_shard);
1	ready
\.
COMMIT;
SELECT id, state FROM append_dependency;
DROP TABLE append_dependency;
DROP TYPE append_state;
RESET ROLE;

-- A new ACL grantee on an existing append table is also transaction-local.
CREATE TABLE append_grantee (id int);
SELECT create_distributed_table('append_grantee', 'id', 'append');
BEGIN;
CREATE ROLE append_new_reader;
GRANT SELECT(id) ON append_grantee TO append_new_reader;
SELECT master_create_empty_shard('append_grantee') AS append_shard \gset
COMMIT;
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS new_grantee_on_both_placements
FROM run_command_on_placements('append_grantee',
    $$SELECT has_column_privilege('append_new_reader', '%s', 'id', 'SELECT')$$);
DROP TABLE append_grantee;
DROP ROLE append_new_reader;

-- Repeated creation must not commit an earlier COPY on the owner's connection.
SET ROLE grant_user_0;
CREATE TABLE append_rollback (id int);
SELECT create_distributed_table('append_rollback', 'id', 'append');
GRANT SELECT ON append_rollback TO grant_user_1;
SELECT master_create_empty_shard('append_rollback') AS append_shard \gset
BEGIN;
COPY append_rollback FROM STDIN WITH (append_to_shard :append_shard);
42
\.
SELECT master_create_empty_shard('append_rollback') AS append_shard \gset
COPY append_rollback FROM STDIN WITH (append_to_shard :append_shard);
43
\.
SELECT count(*) = 2 AND min(id) = 42 AND max(id) = 43 AS uncommitted_shards_visible
FROM append_rollback;
ROLLBACK;
RESET ROLE;
SELECT NOT EXISTS (SELECT FROM pg_dist_cleanup
                   WHERE object_name LIKE 'grant_on_table.append_rollback_%') AS no_deferred_cleanup;
SELECT count(*) = 0 AS earlier_copy_rolled_back FROM append_rollback;
SELECT count(*) = 1 AS only_original_shard_registered
FROM pg_dist_shard WHERE logicalrelid = 'append_rollback'::regclass;
SELECT count(*) = 2 AND bool_and(success AND result = '1') AS only_original_placements_remain
FROM run_command_on_workers($$
    SELECT count(*) FROM pg_class
    WHERE relnamespace = 'grant_on_table'::regnamespace
      AND relname LIKE 'append_rollback_%'
$$);
DROP TABLE append_rollback;

-- INSERT alone permits create-and-COPY; worker CHECK verifies COPY's identity.
SET ROLE grant_user_0;
CREATE TABLE append_caller (id int CHECK (current_user = 'grant_user_1'));
SELECT create_distributed_table('append_caller', 'id', 'append');
GRANT INSERT ON append_caller TO grant_user_1;
RESET ROLE;
SELECT current_user AS acl_test_admin \gset
\c - grant_user_1 - :master_port
SET search_path TO grant_on_table;
SET citus.shard_replication_factor TO 2;
SELECT current_user = 'grant_user_1' AND session_user = current_user
       AND has_table_privilege('append_caller', 'INSERT')
       AND NOT has_table_privilege('append_caller', 'SELECT')
       AND NOT has_schema_privilege('grant_on_table', 'CREATE')
       AND NOT pg_has_role('grant_user_0', 'MEMBER') AS insert_only_login;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT master_create_empty_shard('append_caller') AS append_shard \gset
COPY append_caller FROM STDIN WITH (append_to_shard :append_shard);
42
\.
COMMIT;
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT master_create_empty_shard('append_caller') AS append_shard \gset
COPY append_caller FROM STDIN WITH (append_to_shard :append_shard);
43
\.
ROLLBACK;
\c - :acl_test_admin - :master_port
SET search_path TO grant_on_table;
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;
SELECT count(*) = 1 AND min(id) = 42 AS committed_row_survives_cleanup FROM append_caller;
SELECT count(*) = 1 AS only_committed_shard_registered
FROM pg_dist_shard WHERE logicalrelid = 'append_caller'::regclass;
SELECT count(*) = 2 AND bool_and(success AND result = '1') AS committed_placements_retained
FROM run_command_on_placements('append_caller', 'SELECT count(*) FROM %s');
SELECT count(*) = 2 AND bool_and(success AND result = '1') AS rolled_back_placements_removed
FROM run_command_on_workers($$
    SELECT count(*) FROM pg_class
    WHERE relnamespace = 'grant_on_table'::regnamespace
      AND relname LIKE 'append_caller_%'
$$);
DROP TABLE append_caller;

-- A failed CREATE must not make an unrelated worker table eligible for cleanup.
SET ROLE grant_user_0;
CREATE TABLE append_collision (id int);
SELECT create_distributed_table('append_collision', 'id', 'append');
GRANT INSERT ON append_collision TO grant_user_1;
RESET ROLE;
\c - :acl_test_admin - :worker_1_port
SET citus.enable_ddl_propagation TO off;
CREATE TABLE grant_on_table.append_collision_9876543 (id int);
INSERT INTO grant_on_table.append_collision_9876543 VALUES (41);
CREATE VIEW grant_on_table.collision_sentinel_1 AS
SELECT * FROM grant_on_table.append_collision_9876543;
CREATE TABLE grant_on_table.append_collision_9876544 (id int);
INSERT INTO grant_on_table.append_collision_9876544 VALUES (42);
CREATE VIEW grant_on_table.collision_sentinel_2 AS
SELECT * FROM grant_on_table.append_collision_9876544;
\c - grant_user_1 - :master_port
SET search_path TO grant_on_table;
SET citus.shard_replication_factor TO 2;
SET citus.next_shard_id TO 9876543;
-- Consecutive IDs exercise both placement orders, including savepoint recovery.
SELECT master_create_empty_shard('append_collision');
BEGIN;
SAVEPOINT before_collision;
SELECT master_create_empty_shard('append_collision');
ROLLBACK TO before_collision;
COMMIT;
\c - :acl_test_admin - :master_port
SET search_path TO grant_on_table;
SELECT NOT EXISTS (
    SELECT FROM pg_dist_cleanup JOIN pg_dist_node ON node_group_id = groupid
    WHERE nodeport = :worker_1_port
      AND object_name LIKE 'grant_on_table.append_collision_%'
) AS no_cleanup_for_existing_tables;
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;
SELECT NOT EXISTS (SELECT FROM pg_dist_shard
                   WHERE logicalrelid = 'append_collision'::regclass) AS no_registered_shards;
SELECT count(*) = 2 AND bool_and(success AND result =
       CASE WHEN nodeport = :worker_1_port THEN '2' ELSE '0' END) AS only_sentinels_remain
FROM run_command_on_workers($$
    SELECT count(*)
    FROM pg_class WHERE relnamespace = 'grant_on_table'::regnamespace
      AND relname LIKE 'append_collision_%'
$$);
\c - :acl_test_admin - :worker_1_port
SELECT count(*) = 2 AND sum(id) = 83 AS sentinel_data_and_views_preserved
FROM (SELECT * FROM grant_on_table.collision_sentinel_1
      UNION ALL SELECT * FROM grant_on_table.collision_sentinel_2) AS data;
SET client_min_messages TO ERROR;
DROP TABLE grant_on_table.append_collision_9876543, grant_on_table.append_collision_9876544 CASCADE;
RESET client_min_messages;

-- A previous cleanup record must not be allowed to delete a replacement shard.
\c - grant_user_1 - :master_port
SET search_path TO grant_on_table;
SET citus.shard_replication_factor TO 2;
SET citus.next_shard_id TO 9876545;
BEGIN;
SET LOCAL quote_all_identifiers TO on;
SELECT master_create_empty_shard('append_collision') AS append_shard \gset
ROLLBACK;
SET citus.next_shard_id TO 9876545;
SELECT master_create_empty_shard('append_collision');
\c - :acl_test_admin - :master_port
SELECT bool_and(success) AS abandoned_placements_removed
FROM run_command_on_workers('DROP TABLE grant_on_table.append_collision_9876545');
\c - grant_user_1 - :master_port
SET search_path TO grant_on_table;
SET citus.next_shard_id TO 9876545;
SELECT master_create_empty_shard('append_collision');
\c - :acl_test_admin - :master_port
SET search_path TO grant_on_table;
SELECT count(*) = 2 AS original_cleanup_records_retained
FROM pg_dist_cleanup WHERE object_name = '"grant_on_table"."append_collision_9876545"';
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;
\c - grant_user_1 - :master_port
SET search_path TO grant_on_table;
SET citus.shard_replication_factor TO 2;
SET citus.next_shard_id TO 9876545;
SELECT master_create_empty_shard('append_collision') AS append_shard \gset
COPY append_collision FROM STDIN WITH (append_to_shard :append_shard);
43
\.
\c - :acl_test_admin - :master_port
SET search_path TO grant_on_table;
SET client_min_messages TO ERROR;
CALL citus_cleanup_orphaned_resources();
RESET client_min_messages;
SELECT count(*) = 1 AND min(id) = 43 AS retry_survives_cleanup FROM append_collision;
DROP TABLE append_collision;

-- A failed cleanup COMMIT must abort worker creation before it commits.
CREATE FUNCTION fail_cleanup_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.object_name LIKE 'grant_on_table.append_cleanup_failure_%' THEN
        RAISE EXCEPTION 'injected cleanup commit failure';
    END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER fail_cleanup_commit AFTER INSERT ON pg_dist_cleanup
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_cleanup_commit();
SET ROLE grant_user_0;
CREATE TABLE append_cleanup_failure (id int);
SELECT create_distributed_table('append_cleanup_failure', 'id', 'append');
SET client_min_messages TO ERROR;
SELECT master_create_empty_shard('append_cleanup_failure');
RESET client_min_messages;
RESET ROLE;
DROP TRIGGER fail_cleanup_commit ON pg_dist_cleanup;
DROP FUNCTION fail_cleanup_commit();
SELECT NOT EXISTS (SELECT FROM pg_dist_shard
                   WHERE logicalrelid = 'append_cleanup_failure'::regclass) AS no_registered_shards;
SELECT count(*) = 2 AND bool_and(success AND result = 't') AS no_physical_shards
FROM run_command_on_workers($$
    SELECT NOT EXISTS (SELECT FROM pg_class
                      WHERE relnamespace = 'grant_on_table'::regnamespace
                        AND relname LIKE 'append_cleanup_failure_%')
$$);
DROP TABLE append_cleanup_failure;

-- Historical non-owner grantors still require privileged restoration.
SET ROLE grant_user_0;
CREATE TABLE exported_history (id int);
GRANT SELECT ON exported_history TO grant_user_1 WITH GRANT OPTION;
RESET ROLE;
SET ROLE grant_user_1;
GRANT SELECT ON exported_history TO nogrant_user;
RESET ROLE;
SET ROLE grant_user_0;
SELECT count(*) = 1 AS privileged_restore_required
FROM master_get_table_ddl_events('exported_history') AS ddl
WHERE ddl LIKE '%worker_apply_table_acl%';
DROP TABLE exported_history;
RESET ROLE;

-- New owner-facing helpers must remain callable with hardened creator defaults.
SET client_min_messages TO WARNING;
CREATE DATABASE table_acl_default_privileges;
RESET client_min_messages;
\c table_acl_default_privileges
SET citus.enable_version_checks TO off;
CREATE EXTENSION citus VERSION '14.0-1';
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
ALTER EXTENSION citus UPDATE TO '15.0-1';
RESET citus.enable_version_checks;
SELECT NOT has_function_privilege('grant_user_0',
    'citus_internal.worker_apply_table_acl(text,aclitem[],text,bigint)', 'EXECUTE')
   AND NOT has_function_privilege('grant_user_0',
    'citus_internal.worker_publish_table_acl(bigint,uuid,integer,text)', 'EXECUTE')
    AS snapshot_input_restricted;
CREATE TABLE acl_default_target (id int);
ALTER TABLE acl_default_target OWNER TO grant_user_0;
SET ROLE grant_user_0;
SELECT citus_version() IS NOT NULL AS existing_function_callable;
BEGIN;
SELECT * FROM citus_internal.worker_prepare_table_acl(
    'acl_default_target', NULL, 0, 2) \gset
RESET ROLE;
SELECT citus_internal.worker_publish_table_acl(
    :handle, :'request_id', pg_backend_pid(), '{}');
SET ROLE grant_user_0;
SELECT citus_internal.worker_consume_table_acl();
SELECT relacl IS NOT NULL AND cardinality(relacl) = 0 AS owner_restored_acl
FROM pg_class WHERE oid = 'acl_default_target'::regclass;
COMMIT;
RESET ROLE;
\c regression
SET client_min_messages TO WARNING;
DROP DATABASE table_acl_default_privileges;
RESET client_min_messages;

SET client_min_messages TO ERROR;
DROP SCHEMA grant_on_table CASCADE;
DROP ROLE grant_user_0, grant_user_1, nogrant_user;
RESET client_min_messages;
RESET search_path;
