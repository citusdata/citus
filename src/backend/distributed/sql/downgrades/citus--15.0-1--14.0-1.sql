-- citus--15.0-1--14.0-1
-- downgrade version to 14.0-1

-- The user_catalog_table reloptions set by 15.0-1 are intentionally retained
-- for PostgreSQL 19 logical decoding; this downgrade requires no SQL for them.

-- Retain the planner-safe time_partitions definition: its columns and the
-- time_partition_range function contract are unchanged in 14.0-1.

DROP FUNCTION IF EXISTS citus_internal.get_next_colocation_id();

-- re-create the legacy version that we kept for backward compatibility at Citus 13 and 14
#include "../udfs/worker_adjust_identity_column_seq_ranges/11.3-1.sql"
DROP FUNCTION IF EXISTS citus_internal.adjust_identity_column_seq_settings(regclass, bigint, boolean);

-- re-create the legacy version that we kept for backward compatibility at Citus 13 and 14
-- by using the same definition as in citus--8.3-1--9.0-1.sql
CREATE OR REPLACE FUNCTION worker_apply_sequence_command(create_sequence_command text,
                                                         sequence_type_id regtype DEFAULT 'bigint'::regtype)
    RETURNS VOID
    LANGUAGE C STRICT
    AS 'MODULE_PATHNAME', $$worker_apply_sequence_command$$;
COMMENT ON FUNCTION worker_apply_sequence_command(text,regtype)
    IS 'create a sequence which produces globally unique values';
DROP FUNCTION IF EXISTS pg_catalog.worker_apply_sequence_command(text, regtype, bigint, boolean);

DROP FUNCTION IF EXISTS citus_internal.lock_colocation_id(int, int);

DROP FUNCTION IF EXISTS citus_internal.acquire_placement_colocation_lock(bigint, int);

-- cluster changes block UDFs
DROP FUNCTION IF EXISTS pg_catalog.citus_cluster_changes_block(int);
DROP FUNCTION IF EXISTS pg_catalog.citus_cluster_changes_unblock();
DROP FUNCTION IF EXISTS pg_catalog.citus_cluster_changes_block_status();

-- restore citus_finish_citus_upgrade from 14.0-1
#include "../udfs/citus_finish_citus_upgrade/14.0-1.sql"

DROP FUNCTION IF EXISTS citus_internal.distribute_object(oid, oid, int, boolean);

-- The 'force_logical_auto_identity' value added to citus.shard_transfer_mode cannot be
-- removed on downgrade, because PostgreSQL does not support removing a value from an
-- existing enum type. Leaving the value in place is harmless: the downgraded Citus
-- code never produces it, and LookupShardTransferMode rejects it as an invalid label
-- if a user passes it explicitly. This is a documented no-op.

#include "../udfs/citus_tables/12.0-1.sql"

-- restore the false default for parallel_transfer_colocated_shards
#include "../udfs/citus_rebalance_start/13.2-1.sql"

DROP FUNCTION IF EXISTS citus_internal.worker_apply_table_acl(text, aclitem[], text, bigint);
DROP FUNCTION IF EXISTS citus_internal.worker_prepare_table_acl(text, text, bigint, integer);
DROP FUNCTION IF EXISTS citus_internal.worker_publish_table_acl(bigint, uuid, integer, text);
DROP FUNCTION IF EXISTS citus_internal.worker_consume_table_acl();

#include "../udfs/citus_prepare_pg_upgrade/14.0-1.sql"
#include "../udfs/citus_finish_pg_upgrade/14.0-1.sql"
