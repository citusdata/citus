-- citus--14.0-1--15.0-1
-- bump version to 15.0-1

-- CDC decoder helpers in src/backend/distributed/cdc/cdc_decoder_utils.c scan
-- these three catalogs under historic snapshots. Future decoder catalog scans
-- must also update this migration and catalog accessibility.
ALTER TABLE pg_catalog.pg_dist_partition SET (user_catalog_table = true);
ALTER TABLE pg_catalog.pg_dist_shard SET (user_catalog_table = true);
ALTER TABLE pg_catalog.pg_dist_local_group SET (user_catalog_table = true);

#include "udfs/citus_internal_get_next_colocation_id/15.0-1.sql"

-- drop the legacy version that we kept for backward compatibility at Citus 13 and 14
DROP FUNCTION IF EXISTS pg_catalog.worker_adjust_identity_column_seq_ranges(regclass);
#include "udfs/citus_internal_adjust_identity_column_seq_settings/15.0-1.sql"

-- drop the legacy version that we kept for backward compatibility at Citus 13 and 14
DROP FUNCTION IF EXISTS pg_catalog.worker_apply_sequence_command(text, regtype);
#include "udfs/worker_apply_sequence_command/15.0-1.sql"

#include "udfs/citus_internal_lock_colocation_id/15.0-1.sql"

#include "udfs/citus_internal_acquire_placement_colocation_lock/15.0-1.sql"

-- cluster changes block UDFs
#include "udfs/citus_cluster_changes_block/15.0-1.sql"
#include "udfs/citus_cluster_changes_unblock/15.0-1.sql"
#include "udfs/citus_cluster_changes_block_status/15.0-1.sql"

#include "udfs/citus_internal_distribute_object/15.0-1.sql"

-- fix citus_finish_citus_upgrade to always update last_upgrade_version
#include "udfs/citus_finish_citus_upgrade/15.0-1.sql"

#include "udfs/time_partitions/15.0-1.sql"

-- add the force_logical_auto_identity shard transfer mode, which enables the extra
-- logical-replication capabilities for tables that lack a usable replica identity
ALTER TYPE citus.shard_transfer_mode ADD VALUE IF NOT EXISTS 'force_logical_auto_identity';

#include "udfs/citus_tables/15.0-1.sql"

-- parallel_transfer_colocated_shards now defaults to true
#include "udfs/citus_rebalance_start/15.0-1.sql"

-- track the loaded Citus version of each node in node-local shared memory so the
-- cluster-wide minimum can be read on every node without any catalog changes
#include "udfs/citus_version_num/15.0-1.sql"
#include "udfs/citus_minimum_cluster_version/15.0-1.sql"
#include "udfs/citus_minimum_cluster_version_num/15.0-1.sql"
#include "udfs/citus_node_versions/15.0-1.sql"
#include "udfs/citus_internal_exchange_node_version/15.0-1.sql"
