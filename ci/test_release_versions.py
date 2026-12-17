import tempfile
import unittest
from pathlib import Path

from check_release_versions import EXTENSIONS, check_release_versions


class ReleaseVersionsTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def release(self, product, sql):
        (self.root / "configure.ac").write_text(f"AC_INIT([Citus], [{product}])\n")
        for extension, directory in EXTENSIONS.items():
            path = self.root / directory
            (path / "sql" / "downgrades").mkdir(parents=True, exist_ok=True)
            (path / f"{extension}.control").write_text(f"default_version = '{sql}'\n")
            self.transition(extension, "14.2-1", sql)

    def transition(self, extension, source, target):
        path = self.root / EXTENSIONS[extension] / "sql"
        (path / f"{extension}--{source}--{target}.sql").write_text("-- upgrade\n")
        (path / "downgrades" / f"{extension}--{target}--{source}.sql").write_text(
            "-- downgrade\n"
        )

    def test_minor_release_cannot_retain_previous_sql_minor(self):
        self.release("14.4.0", "14.3-1")
        errors = check_release_versions(self.root)
        self.assertEqual(len(errors), 2)
        self.assertTrue(all("product 14.4 but SQL" in error for error in errors))

    def test_patch_release_keeps_sql_version(self):
        self.release("14.3.2", "14.3-1")
        self.assertEqual(check_release_versions(self.root), [])

    def test_corrective_patch_aligns_sql_minor_with_empty_transitions(self):
        self.release("14.4.1", "14.4-1")
        for extension in EXTENSIONS:
            self.transition(extension, "14.3-1", "14.4-1")
        self.assertEqual(check_release_versions(self.root), [])

    def test_development_release_needs_matching_sql_version(self):
        self.release("15.0devel", "14.3-1")
        self.assertTrue(check_release_versions(self.root))

    def test_matching_development_release(self):
        self.release("15.0devel", "15.0-1")
        self.assertEqual(check_release_versions(self.root), [])

    def test_missing_columnar_transition(self):
        self.release("14.4.0", "14.4-1")
        self.transition("citus", "14.3-1", "14.4-1")
        self.assertIn(
            "matching transitions", "\n".join(check_release_versions(self.root))
        )

    def test_missing_downgrade(self):
        self.release("14.4.0", "14.4-1")
        path = self.root / EXTENSIONS["citus"] / "sql" / "downgrades"
        (path / "citus--14.4-1--14.2-1.sql").unlink()
        self.assertIn("Missing downgrade", "\n".join(check_release_versions(self.root)))

    def test_historical_parity_additions_do_not_change_release_intent(self):
        self.release("15.0devel", "15.0-1")
        self.transition("citus_columnar", "13.4-1", "13.5-1")
        self.assertEqual(check_release_versions(self.root), [])

    def test_unrecognized_product_version_fails_closed(self):
        self.release("not-a-version", "14.4-1")
        with self.assertRaisesRegex(ValueError, "AC_INIT"):
            check_release_versions(self.root)
