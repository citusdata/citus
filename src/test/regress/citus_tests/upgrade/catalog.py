"""Compare extension-owned function catalogs, not SQL source text or version strings."""

import difflib
import json
import subprocess
from pathlib import Path

FUNCTION_CATALOG_QUERY = """
SELECT COALESCE(jsonb_object_agg(
    e.extname || ':' || p.oid::regprocedure::text,
    jsonb_build_object(
        'definition', pg_get_functiondef(p.oid),
        'owner', pg_get_userbyid(p.proowner),
        'acl', (
            SELECT jsonb_agg(
                jsonb_build_array(
                    pg_get_userbyid(a.grantor),
                    CASE WHEN a.grantee = 0 THEN 'PUBLIC'
                         ELSE pg_get_userbyid(a.grantee) END,
                    a.privilege_type, a.is_grantable
                ) ORDER BY a.grantor, a.grantee, a.privilege_type
            )
            FROM aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
        ),
        'comment', obj_description(p.oid, 'pg_proc')
    )
), '{}'::jsonb)
FROM pg_proc p
JOIN pg_depend d ON d.classid = 'pg_proc'::regclass
                AND d.objid = p.oid AND d.objsubid = 0
                AND d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'
JOIN pg_extension e ON e.oid = d.refobjid
WHERE e.extname IN ('citus', 'citus_columnar') AND p.prokind <> 'a';
"""


def psql(bindir, port, database, query):
    return subprocess.check_output(
        [
            str(Path(bindir) / "psql"),
            "-XqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-p",
            str(port),
            "-d",
            database,
            "-c",
            query,
        ],
        text=True,
    )


def read_function_catalog(bindir, port, database):
    return json.loads(
        psql(
            bindir,
            port,
            database,
            "SET search_path = pg_catalog; " + FUNCTION_CATALOG_QUERY,
        )
    )


def assert_same_function_catalog(upgraded, fresh):
    if upgraded != fresh:
        changed = sorted(
            name
            for name in upgraded.keys() | fresh.keys()
            if upgraded.get(name) != fresh.get(name)
        )
        diff = "".join(
            difflib.unified_diff(
                json.dumps(upgraded, sort_keys=True, indent=2).splitlines(True),
                json.dumps(fresh, sort_keys=True, indent=2).splitlines(True),
                fromfile="upgraded function catalog",
                tofile="fresh function catalog",
            )
        )
        raise RuntimeError(
            "Upgraded extension functions differ from a fresh installation. "
            "Add a forward migration that reapplies the affected definitions; "
            "editing historical SQL alone does not update installed databases.\n"
            f"Affected routines: {', '.join(changed)}\n" + diff
        )


def create_catalog_database(bindir, port, database):
    psql(bindir, port, "postgres", f"CREATE DATABASE {database} TEMPLATE template0")
    psql(
        bindir,
        port,
        database,
        "CREATE EXTENSION citus; CREATE EXTENSION citus_columnar;",
    )


def check_upgrade_catalog(bindir, port):
    psql(
        bindir,
        port,
        "citus_upgrade_catalog",
        "ALTER EXTENSION citus UPDATE; ALTER EXTENSION citus_columnar UPDATE;",
    )
    create_catalog_database(bindir, port, "citus_fresh_catalog")
    assert_same_function_catalog(
        read_function_catalog(bindir, port, "citus_upgrade_catalog"),
        read_function_catalog(bindir, port, "citus_fresh_catalog"),
    )
    for database in ("citus_upgrade_catalog", "citus_fresh_catalog"):
        psql(bindir, port, "postgres", f"DROP DATABASE {database}")
