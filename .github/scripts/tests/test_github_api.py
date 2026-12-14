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

    def test_tag_exists_returns_false_on_404(self):
        def fake_gh(args):
            if args[-1].endswith("/v15.0.0"):
                return 0, json.dumps({"ref": "refs/tags/v15.0.0"}), ""
            return 1, "", "gh: Not Found (HTTP 404)\n"

        client = github_api.GitHubClient(run_gh=fake_gh)

        self.assertTrue(client.tag_exists("citusdata/docker", "v15.0.0"))
        self.assertFalse(client.tag_exists("citusdata/docker", "v99.0.0"))

    def test_list_open_issues_excludes_prs_and_filters_title_and_creator(self):
        pages = [
            [
                {
                    "number": 20,
                    "title": "Weekly release drift report",
                    "user": {"login": "github-actions[bot]"},
                    "pull_request": {"url": "https://example.invalid/pr/20"},
                },
                {
                    "number": 12,
                    "title": "Weekly release drift report",
                    "user": {"login": "external-user"},
                },
                {
                    "number": 15,
                    "title": "Weekly release drift report",
                    "user": {"login": "github-actions[bot]"},
                },
            ],
            [{"number": 10, "title": "Unrelated issue", "user": {"login": "dev"}}],
        ]
        client = github_api.GitHubClient(run_gh=lambda _: (0, json.dumps(pages), ""))

        matched = client.list_open_issues(
            "citusdata/citus",
            title="Weekly release drift report",
            creator="github-actions[bot]",
        )
        self.assertEqual([item["number"] for item in matched], [15])


if __name__ == "__main__":
    unittest.main()
