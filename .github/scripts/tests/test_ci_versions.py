"""Scenario tests for loading and validating .github/ci-versions.json."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import ci_versions  # noqa: E402


def _base_config():
    return {
        "the_process_branch": "master",
        "the_process_sha": "68a2654184b1eb8a8ebe4b4b231108676e31de42",
        "image_suffix": "-v68a2654",
        "postgres": {"17": "17.12", "18": "18.7", "19": "19.0"},
        "default_pg_major": "18",
        "upgrade_test_pg": ["17", "18"],
        "style_checker_tools_version": "0.8.33",
    }


class CiVersionsTests(unittest.TestCase):
    def test_builds_expected_outputs_from_ci_versions_config(self):
        config = ci_versions.parse_ci_versions(_base_config())
        outputs = ci_versions.build_action_outputs(config)
        bundle = json.loads(outputs["json"])

        self.assertEqual(outputs["image_suffix"], "-v68a2654")
        self.assertEqual(outputs["style_checker_tools_version"], "0.8.33")
        self.assertEqual(outputs["default_pg_major"], "18")
        self.assertEqual(outputs["sql_snapshot_pg_version"], "18.7")
        self.assertEqual(outputs["upgrade_pg_versions"], "17.12-18.7-19.0")
        self.assertEqual(bundle["pg_majors"], [17, 18, 19])
        self.assertEqual(
            bundle["pg_versions"],
            [
                {"major": "17", "full": "17.12"},
                {"major": "18", "full": "18.7"},
                {"major": "19", "full": "19.0"},
            ],
        )
        self.assertEqual(
            bundle["pg_by_major"],
            {
                "17": {"major": "17", "full": "17.12"},
                "18": {"major": "18", "full": "18.7"},
                "19": {"major": "19", "full": "19.0"},
            },
        )
        self.assertEqual(
            bundle["pg_upgrade_pairs"],
            [
                {"old": "17", "old_full": "17.12", "new": "18", "new_full": "18.7"},
                {"old": "18", "old_full": "18.7", "new": "19", "new_full": "19.0"},
                {"old": "17", "old_full": "17.12", "new": "19", "new_full": "19.0"},
            ],
        )
        self.assertEqual(bundle["upgrade_test_pg"], ["17", "18"])
        self.assertEqual(
            bundle["citus_upgrade_pg"],
            [
                {"major": "17", "full": "17.12"},
                {"major": "18", "full": "18.7"},
            ],
        )

    def test_repository_ci_versions_file_is_valid_and_consistent(self):
        config = ci_versions.load_ci_versions(
            REPO_ROOT / ".github" / "ci-versions.json"
        )
        outputs = ci_versions.build_action_outputs(config)
        bundle = json.loads(outputs["json"])

        expected_majors = sorted(config["postgres"], key=int)
        self.assertIn(config["default_pg_major"], config["postgres"])
        self.assertEqual(
            outputs["sql_snapshot_pg_version"],
            config["postgres"][config["default_pg_major"]],
        )
        self.assertEqual(bundle["pg_majors"], [int(major) for major in expected_majors])
        self.assertEqual(
            [entry["major"] for entry in bundle["pg_versions"]], expected_majors
        )
        self.assertEqual(
            [entry["major"] for entry in bundle["citus_upgrade_pg"]],
            config["upgrade_test_pg"],
        )

    def test_filters_to_subset_of_majors_for_nightly_workflows(self):
        config = ci_versions.parse_ci_versions(_base_config())
        outputs = ci_versions.build_action_outputs(config, majors_csv="18, 17")
        bundle = json.loads(outputs["json"])

        self.assertEqual(outputs["sql_snapshot_pg_version"], "18.7")
        self.assertEqual(outputs["upgrade_pg_versions"], "17.12-18.7")
        self.assertEqual(bundle["pg_majors"], [17, 18])
        self.assertEqual(
            bundle["pg_versions"],
            [
                {"major": "17", "full": "17.12"},
                {"major": "18", "full": "18.7"},
            ],
        )
        self.assertEqual(
            bundle["pg_upgrade_pairs"],
            [{"old": "17", "old_full": "17.12", "new": "18", "new_full": "18.7"}],
        )

    def test_accepts_prerelease_version_without_tilde_and_rejects_tilde(self):
        prerelease = _base_config()
        prerelease["postgres"]["19"] = "19rc1"
        parsed = ci_versions.parse_ci_versions(prerelease)
        self.assertEqual(parsed["postgres"]["19"], "19rc1")

        debian_style = _base_config()
        debian_style["postgres"]["19"] = "19~rc1"
        with self.assertRaises(ValueError):
            ci_versions.parse_ci_versions(debian_style)

    def test_supports_adding_a_fourth_postgres_major_without_editing_action(self):
        four_majors = _base_config()
        four_majors["postgres"] = {
            "20": "20beta1",
            "17": "17.12",
            "19": "19.0",
            "18": "18.7",
        }
        outputs = ci_versions.build_action_outputs(
            ci_versions.parse_ci_versions(four_majors)
        )
        bundle = json.loads(outputs["json"])

        self.assertEqual(bundle["pg_majors"], [17, 18, 19, 20])
        self.assertEqual(
            [(pair["old"], pair["new"]) for pair in bundle["pg_upgrade_pairs"]],
            [
                ("17", "18"),
                ("18", "19"),
                ("19", "20"),
                ("17", "19"),
                ("18", "20"),
                ("17", "20"),
            ],
        )

    def test_rejects_misconfigured_versions_and_unknown_major_filter(self):
        misconfigured = [
            ("default major missing", {"default_pg_major": "16"}),
            ("upgrade major missing", {"upgrade_test_pg": ["16", "18"]}),
            ("version major mismatch", {"postgres": {"17": "18.7", "18": "18.7"}}),
            ("missing image suffix", {"image_suffix": ""}),
        ]
        for label, override in misconfigured:
            with self.subTest(case=label):
                candidate = _base_config()
                candidate.update(override)
                with self.assertRaises(ValueError):
                    ci_versions.parse_ci_versions(candidate)

        config = ci_versions.parse_ci_versions(_base_config())
        with self.assertRaises(ValueError):
            ci_versions.build_action_outputs(config, majors_csv="16")

    def test_cli_writes_all_outputs_to_github_output_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "github_output.txt"
            versions_file = REPO_ROOT / ".github" / "ci-versions.json"
            exit_code = ci_versions.main(
                ["--file", str(versions_file), "--github-output", str(output_file)]
            )
            self.assertEqual(exit_code, 0)

            written = dict(
                line.split("=", 1)
                for line in output_file.read_text(encoding="utf-8").splitlines()
            )
            self.assertEqual(
                set(written),
                {
                    "image_suffix",
                    "style_checker_tools_version",
                    "default_pg_major",
                    "sql_snapshot_pg_version",
                    "upgrade_pg_versions",
                    "json",
                },
            )


if __name__ == "__main__":
    unittest.main()
