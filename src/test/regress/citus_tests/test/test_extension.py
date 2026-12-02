import psycopg
import pytest
from common import PG_MAJOR_VERSION


def test_create_drop_citus(coord):
    with coord.cur() as cur1:
        with coord.cur() as cur2:
            # Conn1 drops the extension
            # and Conn2 cannot use it.
            cur1.execute("DROP EXTENSION citus")

            with pytest.raises(psycopg.errors.UndefinedFunction):
                # Conn1 dropped the extension. citus_version udf
                # cannot be found.sycopg.errors.UndefinedFunction
                # is expected here.
                cur2.execute("SELECT citus_version();")

            # Conn2 creates the extension,
            # Conn1 is able to use it immediadtely.
            cur2.execute("CREATE EXTENSION citus")
            cur1.execute("SELECT citus_version();")
            cur1.execute("DROP EXTENSION citus;")

    with coord.cur() as cur1:
        with coord.cur() as cur2:
            # A connection is able to create and use the extension
            # within a transaction block.
            cur1.execute("BEGIN;")
            cur1.execute("CREATE TABLE t1(id int);")
            cur1.execute("CREATE EXTENSION citus;")
            cur1.execute("SELECT create_reference_table('t1')")
            cur1.execute("ABORT;")

            # Conn1 aborted so Conn2 is be able to create and
            # use the extension within a transaction block.
            cur2.execute("BEGIN;")
            cur2.execute("CREATE TABLE t1(id int);")
            cur2.execute("CREATE EXTENSION citus;")
            cur2.execute("SELECT create_reference_table('t1')")
            cur2.execute("COMMIT;")

            # Conn2 commited so Conn1 is be able to use the
            # extension immediately.
            cur1.execute("SELECT citus_version();")


@pytest.mark.skipif(PG_MAJOR_VERSION < 18, reason="requires extension_control_path")
@pytest.mark.parametrize(
    "minor_step,schema_step,remarked",
    [(0, 1, False), (1, 1, True), (0, -1, True)],
    ids=["patch", "minor", "downgrade"],
)
def test_upgrade_object_marking(coord, tmp_path, minor_step, schema_step, remarked):
    version_sql = "SELECT extversion FROM pg_extension WHERE extname = 'citus'"
    old = coord.sql_value(version_sql)
    release, schema = old.split("-")
    major, minor = release.split(".")
    target = f"{major}.{int(minor) + minor_step}-{int(schema) + schema_step}"

    # Make the target available only to this connection, without changing the install.
    extdir = tmp_path / "extension"
    extdir.mkdir()
    (extdir / "citus.control").write_text(f"default_version = '{target}'\n")
    (extdir / f"citus--{old}--{target}.sql").write_text("SELECT 1;\n")

    with coord.conn() as conn, conn.transaction(force_rollback=True):
        conn.execute("CREATE VIEW upgrade_probe AS SELECT 1 AS n")
        probe = (
            "FROM pg_dist_object WHERE classid = 'pg_class'::regclass "
            "AND objid = 'upgrade_probe'::regclass"
        )
        conn.execute(f"DELETE {probe}")
        conn.execute(
            "SELECT set_config('extension_control_path', %s, true)", (str(tmp_path),)
        )
        conn.execute("ALTER EXTENSION citus UPDATE")
        assert conn.execute(version_sql).fetchone() == (target,)
        is_marked = conn.execute(f"SELECT EXISTS (SELECT 1 {probe})").fetchone()[0]
        assert is_marked == remarked
