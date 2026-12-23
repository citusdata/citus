-- citus--15.0-1--16.0-1
-- bump version to 16.0-1

-- track the loaded Citus version of each node in node-local shared memory so the
-- cluster-wide minimum can be read on every node without any catalog changes
#include "udfs/citus_version_num/16.0-1.sql"
#include "udfs/citus_minimum_cluster_version/16.0-1.sql"
#include "udfs/citus_minimum_cluster_version_num/16.0-1.sql"
#include "udfs/citus_node_versions/16.0-1.sql"
#include "udfs/citus_internal_exchange_node_version/16.0-1.sql"
