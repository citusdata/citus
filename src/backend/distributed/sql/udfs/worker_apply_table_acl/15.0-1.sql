CREATE OR REPLACE FUNCTION citus_internal.worker_apply_table_acl(relation_name text,
                                                                privileges aclitem[],
                                                                column_name text DEFAULT NULL,
                                                                shard_id bigint DEFAULT 0)
    RETURNS VOID
    LANGUAGE C
    AS 'MODULE_PATHNAME', $$worker_apply_table_acl$$;
COMMENT ON FUNCTION citus_internal.worker_apply_table_acl(text, aclitem[], text, bigint)
    IS 'restore a table or column ACL snapshot during privileged metadata replay';
REVOKE ALL ON FUNCTION citus_internal.worker_apply_table_acl(text, aclitem[], text, bigint)
    FROM PUBLIC;

CREATE FUNCTION citus_internal.worker_prepare_table_acl(
    relation_name text, column_name text, shard_id bigint, snapshot_size integer,
    OUT handle bigint, OUT request_id uuid, OUT receiver_pid integer)
RETURNS record
LANGUAGE C
AS 'MODULE_PATHNAME', $$worker_prepare_table_acl$$;
COMMENT ON FUNCTION citus_internal.worker_prepare_table_acl(text, text, bigint, integer)
    IS 'prepare a table or column ACL restoration request for the current user and transaction';

CREATE FUNCTION citus_internal.worker_publish_table_acl(
    handle bigint, request_id uuid, receiver_pid integer, snapshot text)
RETURNS void
LANGUAGE C STRICT
AS 'MODULE_PATHNAME', $$worker_publish_table_acl$$;
COMMENT ON FUNCTION citus_internal.worker_publish_table_acl(bigint, uuid, integer, text)
    IS 'publish a privileged ACL snapshot to a prepared restoration request';

REVOKE ALL ON FUNCTION citus_internal.worker_publish_table_acl(bigint, uuid, integer, text) FROM PUBLIC;

CREATE FUNCTION citus_internal.worker_consume_table_acl()
RETURNS void
LANGUAGE C
AS 'MODULE_PATHNAME', $$worker_consume_table_acl$$;
COMMENT ON FUNCTION citus_internal.worker_consume_table_acl()
    IS 'restore an approved table or column ACL snapshot once in the receiving transaction';

GRANT EXECUTE ON FUNCTION
    citus_internal.worker_prepare_table_acl(text, text, bigint, integer),
    citus_internal.worker_consume_table_acl()
TO PUBLIC;
