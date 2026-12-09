CREATE OR REPLACE FUNCTION pg_catalog.citus_version_num()
    RETURNS integer
    LANGUAGE C STRICT
    AS 'MODULE_PATHNAME', $$citus_version_num$$;
COMMENT ON FUNCTION pg_catalog.citus_version_num()
    IS 'returns the loaded Citus library version as an integer (major*10000 + minor*100 + patch)';
