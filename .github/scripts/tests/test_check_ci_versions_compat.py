"""Table-driven scenario tests for check_ci_versions_compat.py."""

import json
import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_ci_versions_compat as compat  # noqa: E402

ACTION_PATH = REPO_ROOT / ".github" / "actions" / "load-ci-versions" / "action.yml"


def _valid_versions_json():
    return json.dumps(
        {
            "the_process_branch": "release-14",
            "the_process_sha": "68a2654184b1eb8a8ebe4b4b231108676e31de42",
            "image_suffix": "-v68a2654",
            "postgres": {"16": "16.12", "17": "17.12", "18": "18.7"},
            "default_pg_major": "18",
            "upgrade_test_pg": ["16", "17", "18"],
            "style_checker_tools_version": "0.8.33",
        }
    )


class CheckCiVersionsCompatTests(unittest.TestCase):
    def test_release_branch_compatibility_scenarios(self):
        required_outputs = compat.read_action_outputs(ACTION_PATH)
        valid = _valid_versions_json()

        def drop_and_blank_outputs(content, majors):
            outputs = compat.load_outputs(content, majors)
            outputs.pop("json", None)
            outputs["image_suffix"] = ""
            return outputs

        def raise_fetch_error(_branch):
            raise RuntimeError("git show failed: HTTP 500")

        cases = [
            {
                "name": "valid_file_passes",
                "branches": ["main", "release-14.0", "release-14.0-backport"],
                "read_file": {
                    "main": "{",
                    "release-14.0": valid,
                    "release-14.0-backport": "{",
                }.get,
                "expected_checked": ["release-14.0"],
                "expected_majors": ["", "16,17"],
            },
            {
                "name": "invalid_file_fails_with_branch_name",
                "branches": ["release-13.2"],
                "read_file": {"release-13.2": '{"postgres": {}}'}.get,
                "expected_checked": ["release-13.2"],
                "expected_majors": [""],
                "expected_error_parts": ["release-13.2"],
            },
            {
                "name": "missing_or_empty_output_fails",
                "branches": ["release-15.0"],
                "read_file": {"release-15.0": valid}.get,
                "loader": drop_and_blank_outputs,
                "expected_checked": ["release-15.0"],
                "expected_majors": [""],
                "expected_error_parts": ["release-15.0", "image_suffix", "json"],
            },
            {
                "name": "branch_without_file_is_skipped",
                "branches": ["release-11.0", "release-14.0"],
                "read_file": {"release-11.0": None, "release-14.0": valid}.get,
                "expected_checked": ["release-14.0"],
                "expected_majors": ["", "16,17"],
            },
            {
                "name": "non_404_error_fails",
                "branches": ["release-14.0"],
                "read_file": raise_fetch_error,
                "expect_raise": True,
            },
        ]

        for case in cases:
            with self.subTest(case=case["name"]):
                seen_majors = []
                loader = case.get("loader", compat.load_outputs)

                def recording_loader(content, majors, fn=loader, seen=seen_majors):
                    seen.append(majors)
                    return fn(content, majors)

                if case.get("expect_raise"):
                    with self.assertRaisesRegex(RuntimeError, "HTTP 500"):
                        compat.check_release_branches(
                            case["branches"],
                            case["read_file"],
                            required_outputs,
                            recording_loader,
                        )
                    continue

                checked, errors = compat.check_release_branches(
                    case["branches"],
                    case["read_file"],
                    required_outputs,
                    recording_loader,
                )
                self.assertEqual(checked, case["expected_checked"])
                self.assertEqual(seen_majors, case["expected_majors"])
                expected_parts = case.get("expected_error_parts", [])
                if not expected_parts:
                    self.assertEqual(errors, [])
                else:
                    self.assertEqual(len(errors), 1)
                    for part in expected_parts:
                        self.assertIn(part, errors[0])


if __name__ == "__main__":
    unittest.main()
