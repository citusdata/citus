"""Scenario tests for the `gh api` wrapper."""

import json
import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import github_api  # noqa: E402


class GitHubApiTests(unittest.TestCase):
    def test_missing_file_returns_none_while_other_errors_raise(self):
        def fake_gh(args):
            if "ref=missing" in args[-1]:
                return 1, "", "gh: Not Found (HTTP 404)\n"
            if "ref=rate-limited" in args[-1]:
                return 1, "", "gh: API rate limit exceeded (HTTP 403)\n"
            return 0, '{"default_pg_major": "18"}\n', ""

        client = github_api.GitHubClient(run_gh=fake_gh)

        self.assertEqual(
            client.fetch_file("citusdata/citus", ".github/ci-versions.json", "main"),
            '{"default_pg_major": "18"}\n',
        )
        self.assertIsNone(
            client.fetch_file("citusdata/citus", ".github/ci-versions.json", "missing")
        )
        with self.assertRaises(github_api.GitHubApiError):
            client.fetch_file(
                "citusdata/citus", ".github/ci-versions.json", "rate-limited"
            )

    def test_list_branches_combines_paginated_responses(self):
        pages = [
            [{"name": "main"}, {"name": "release-14.0"}],
            [{"name": "release-13.2"}],
        ]
        client = github_api.GitHubClient(run_gh=lambda _: (0, json.dumps(pages), ""))

        self.assertEqual(
            client.list_branches("citusdata/citus"),
            ["main", "release-14.0", "release-13.2"],
        )


if __name__ == "__main__":
    unittest.main()
