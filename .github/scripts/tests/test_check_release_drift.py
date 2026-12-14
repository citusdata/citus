"""Scenario tests for the weekly release drift check."""

import http.client
import io
import json
import sys
import unittest
import urllib.error
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_release_drift as drift  # noqa: E402
import github_api  # noqa: E402

SHA_MASTER = "68a2654111111111111111111111111111111111"
SHA_MASTER_NEWER = "99bbccdd22222222222222222222222222222222"
SHA_R14 = "44556677889900aabbccddeeff00112233445566"


class FakeDriftClient:
    """In-memory fake matching GitHubClient methods used by check_release_drift."""

    def __init__(self):
        self.branches = {
            "citusdata/citus": [
                "main",
                "release-15.0",
                "release-14.0",
                "release-13.2",
                "topic/dev",
            ],
            "citusdata/the-process": ["master", "release-14"],
        }
        self.branch_heads = {
            ("citusdata/the-process", "master"): SHA_MASTER,
            ("citusdata/the-process", "release-14"): SHA_R14,
        }
        self.tags = {
            "citusdata/citus": [
                "v15.0.0",
                "v14.4.0",
                "v14.4.1",
                "v13.6.0",
                "v13.6.1",
                "v13.5.0",
                "v12.1.18",
                "v11.3.0",
                "v15.0.0_rc1",
            ],
            "citusdata/docker": ["v15.0.0"],
            "citusdata/tools": [
                "v0.8.9",
                "v0.8.42",
                "vtest",
                "v0.8.41-dev",
                "v0.8.41",
            ],
        }
        self.files = {
            ("citusdata/citus", ".github/ci-versions.json", "main"): json.dumps(
                {
                    "the_process_branch": "master",
                    "the_process_sha": SHA_MASTER,
                    "image_suffix": "-v68a2654",
                    "postgres": {"17": "17.12", "18": "18.7", "19": "19.0"},
                    "default_pg_major": "18",
                    "upgrade_test_pg": ["17", "18"],
                    "style_checker_tools_version": "0.8.33",
                }
            ),
            (
                "citusdata/citus",
                ".github/ci-versions.json",
                "release-15.0",
            ): json.dumps(
                {
                    "the_process_branch": "master",
                    "the_process_sha": SHA_MASTER,
                    "image_suffix": "-v68a2654",
                    "postgres": {"17": "17.12", "18": "18.7", "19": "19.0"},
                    "default_pg_major": "18",
                    "upgrade_test_pg": ["17", "18"],
                    "style_checker_tools_version": "0.8.33",
                }
            ),
            ("citusdata/citus", ".github/ci-versions.json", "release-14.0"): json.dumps(
                {
                    "the_process_branch": "release-14",
                    "the_process_sha": SHA_R14,
                    "image_suffix": "-v4455667",
                    "postgres": {"16": "16.16", "17": "17.12", "18": "18.7"},
                    "default_pg_major": "18",
                    "upgrade_test_pg": ["16", "17"],
                    "style_checker_tools_version": "0.8.33",
                }
            ),
            ("citusdata/citus", ".devcontainer/Dockerfile", "main"): (
                "RUN MAKEFLAGS='-j' pgenv build 17.12\n"
                "RUN MAKEFLAGS='-j' pgenv build 18.7\n"
                "RUN pgenv switch 18.7\n"
            ),
            ("citusdata/citus", ".devcontainer/Dockerfile", "release-15.0"): (
                "RUN MAKEFLAGS='-j' pgenv build 17.12\n"
                "RUN MAKEFLAGS='-j' pgenv build 18.7\n"
                "RUN pgenv switch 18.7\n"
            ),
            ("citusdata/citus", ".devcontainer/Dockerfile", "release-14.0"): (
                "RUN MAKEFLAGS='-j' pgenv build 16.16\n"
                "RUN MAKEFLAGS='-j' pgenv build 17.12\n"
                "RUN MAKEFLAGS='-j' pgenv build 18.7\n"
                "RUN pgenv switch 18.7\n"
            ),
            ("citusdata/the-process", "versions.json", SHA_MASTER): json.dumps(
                {
                    "line": "master",
                    "postgres": {"17": "17.12", "18": "18.7", "19": "19.0"},
                    "default_pg_major": "18",
                    "upgrade_test_pg": ["17", "18"],
                    "upgrade_from": {"17": ["v13.6.0"], "18": ["v14.4.0"]},
                    "style_checker_tools_version": "0.8.33",
                }
            ),
            ("citusdata/the-process", "versions.json", SHA_R14): json.dumps(
                {
                    "line": "release-14",
                    "postgres": {"16": "16.16", "17": "17.12", "18": "18.7"},
                    "default_pg_major": "18",
                    "upgrade_test_pg": ["16", "17"],
                    "upgrade_from": {
                        "16": ["v12.1.18", "v13.6.0"],
                        "17": ["v13.6.0"],
                    },
                    "style_checker_tools_version": "0.8.33",
                }
            ),
            ("citusdata/docker", "Dockerfile", "master"): (
                "FROM postgres:18.7\n"
                "ARG VERSION=15.0.0\n"
                "ENV CITUS_VERSION=${VERSION}.citus-1\n"
            ),
            ("citusdata/docker", "pkgvars", "master"): (
                "postgres_18_version=18.7\npostgres_17_version=17.12\n"
            ),
            ("citusdata/docker", "README.md", "master"): (
                "By default uses PostgreSQL 18.7.\n"
            ),
            (
                "citusdata/packaging",
                ".github/actions/setup-tools/action.yml",
                "develop",
            ): (
                "runs:\n  steps:\n    - uses: "
                "citusdata/tools/.github/actions/setup-tools@v0.8.42\n"
            ),
            (
                "citusdata/docker",
                ".github/actions/setup-tools/action.yml",
                "master",
            ): (
                "runs:\n  steps:\n    - uses: "
                "citusdata/tools/.github/actions/setup-tools@v0.8.42\n"
            ),
        }
        self.compares = {}
        self.file_errors = {}
        self.open_issues = []
        self.created_issues = []
        self.updated_issues = []
        self.closed_issues = []
        self._next_issue = 100

    def list_branches(self, repo):
        return list(self.branches[repo])

    def list_tags(self, repo):
        return list(self.tags[repo])

    def tag_exists(self, repo, tag_name):
        return tag_name in self.tags.get(repo, [])

    def get_branch_head_sha(self, repo, branch):
        return self.branch_heads.get((repo, branch))

    def fetch_file(self, repo, path, ref):
        key = (repo, path, ref)
        if key in self.file_errors:
            raise github_api.GitHubApiError(self.file_errors[key])
        return self.files.get(key)

    def compare_commits_details(self, repo, base_sha, head_sha):
        return self.compares.get(
            (repo, base_sha, head_sha), {"status": "identical", "files": []}
        )

    def list_open_issues(self, repo, title=None, creator=None):
        return [
            issue
            for issue in self.open_issues
            if (title is None or issue["title"] == title)
            and (creator is None or (issue.get("user") or {}).get("login") == creator)
        ]

    def create_issue(self, repo, title, body):
        self._next_issue += 1
        issue = {
            "number": self._next_issue,
            "title": title,
            "body": body,
            "user": {"login": "github-actions[bot]"},
        }
        self.open_issues.append(issue)
        self.created_issues.append(issue)
        return issue

    def update_issue_body(self, repo, issue_number, body):
        for issue in self.open_issues:
            if issue["number"] == issue_number:
                issue["body"] = body
                self.updated_issues.append((issue_number, body))
                return issue
        raise AssertionError(f"Unknown issue {issue_number}")

    def close_issue(self, repo, issue_number, comment=None):
        self.open_issues = [i for i in self.open_issues if i["number"] != issue_number]
        self.closed_issues.append((issue_number, comment))
        return {"number": issue_number, "state": "closed"}


class FakeHttp:
    """In-memory HTTP stub for packagecloud, PGXN, and Docker Hub."""

    def __init__(self):
        self.responses = {
            drift.APT_PACKAGES_INDEX_URL: (
                200,
                "\n".join(
                    [
                        "Package: postgresql-17-citus-15.0",
                        "Version: 15.0.0.citus-1",
                        "",
                        "Package: postgresql-18-citus-15.0",
                        "Version: 15.0.0.citus-1",
                        "",
                        "Package: postgresql-19-citus-15.0",
                        "Version: 15.0.0.citus-1",
                        "",
                        "Package: postgresql-16-citus-14.4",
                        "Version: 14.4.1.citus-1",
                        "",
                        "Package: postgresql-17-citus-14.4",
                        "Version: 14.4.1.citus-1",
                        "",
                        "Package: postgresql-18-citus-14.4",
                        "Version: 14.4.1.citus-1",
                        "",
                    ]
                ),
            ),
            drift.PGXN_CITUS_URL: (200, json.dumps({"version": "15.0.0"})),
            drift.DOCKER_HUB_TAG_URL.format(tag="15.0.0"): (200, '{"name": "15.0.0"}'),
        }

    def __call__(self, url):
        value = self.responses.get(url)
        if value is None:
            return 404, ""
        if isinstance(value, Exception):
            raise value
        return value


class WeeklyReleaseDriftTests(unittest.TestCase):
    def test_all_clear_closes_existing_open_issue_with_comment(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.open_issues.append(
            {
                "number": 42,
                "title": drift.ISSUE_TITLE,
                "body": "old report",
                "user": {"login": "github-actions[bot]"},
            }
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(items, [])

        result = drift.sync_drift_issue(
            client, "citusdata/citus", items, creator="github-actions[bot]"
        )
        self.assertEqual(result["action"], "closed")
        self.assertEqual(client.closed_issues, [(42, drift.CLOSE_COMMENT)])
        self.assertEqual(client.open_issues, [])

    def test_one_item_behind_opens_issue_and_second_run_updates_same_issue(self):
        client = FakeDriftClient()
        http = FakeHttp()
        http.responses[drift.PGXN_CITUS_URL] = (200, json.dumps({"version": "14.4.1"}))

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)
        self.assertEqual(items[0].category, "PGXN")

        first = drift.sync_drift_issue(client, "citusdata/citus", items)
        self.assertEqual(first["action"], "opened")
        self.assertEqual(len(client.created_issues), 1)
        self.assertIn(drift.DRIFT_GUIDE_URL, client.created_issues[0]["body"])
        self.assertIn(
            ".github/skills/citus-release-process/references/drift-report.md",
            client.created_issues[0]["body"],
        )
        self.assertIn("15.0.0", client.created_issues[0]["body"])
        self.assertIn("14.4.1", client.created_issues[0]["body"])

        # A second run with an additional drift item updates the same open issue.
        client.files[("citusdata/citus", ".devcontainer/Dockerfile", "main")] = (
            "RUN MAKEFLAGS='-j' pgenv build 17.7\n"
            "RUN MAKEFLAGS='-j' pgenv build 18.3\n"
            "RUN pgenv switch 18.3\n"
        )
        items_second = drift.run_all_checks(client, http_get=http)
        second = drift.sync_drift_issue(client, "citusdata/citus", items_second)
        self.assertEqual(second["action"], "updated")
        self.assertEqual(second["issue_number"], first["issue_number"])
        self.assertEqual(len(client.created_issues), 1)
        self.assertEqual(len(client.updated_issues), 1)
        self.assertIn("Devcontainer", client.updated_issues[0][1])

    def test_unreachable_source_reports_could_not_check(self):
        client = FakeDriftClient()
        http = FakeHttp()
        http.responses[drift.PGXN_CITUS_URL] = drift.HttpFetchError(
            "HTTP 503 from https://api.pgxn.org/dist/citus.json"
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertTrue(items[0].could_not_check)
        body = drift.render_report(items)
        self.assertIn("could not check", body)
        self.assertIn("PGXN Citus version", body)

    def test_dev_image_suffix_and_ci_version_drift_are_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        main_cfg = json.loads(
            client.files[("citusdata/citus", ".github/ci-versions.json", "main")]
        )
        main_cfg["image_suffix"] = "-dev-68a2654"
        main_cfg["style_checker_tools_version"] = "0.8.32"
        client.files[("citusdata/citus", ".github/ci-versions.json", "main")] = (
            json.dumps(main_cfg)
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 2)
        self.assertTrue(all(not item.could_not_check for item in items))
        self.assertEqual({item.found for item in items}, {"-dev-68a2654", "0.8.32"})

    def test_the_process_docs_only_commit_ignored_while_image_commit_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.branch_heads[("citusdata/the-process", "master")] = SHA_MASTER_NEWER
        client.files[("citusdata/the-process", "versions.json", SHA_MASTER_NEWER)] = (
            client.files[("citusdata/the-process", "versions.json", SHA_MASTER)]
        )

        client.compares[("citusdata/the-process", SHA_MASTER, SHA_MASTER_NEWER)] = {
            "status": "ahead",
            "files": ["README.md"],
        }
        self.assertEqual(drift.run_all_checks(client, http_get=http), [])

        for changed_path in (
            "circleci/images/extbuilder/Dockerfile",
            ".github/workflows/reusable-build-test-images.yml",
        ):
            with self.subTest(changed_path=changed_path):
                client.compares[
                    ("citusdata/the-process", SHA_MASTER, SHA_MASTER_NEWER)
                ] = {
                    "status": "ahead",
                    "files": [changed_path],
                }
                items = drift.run_all_checks(client, http_get=http)
                self.assertEqual(len(items), 2)
                self.assertTrue(all(not item.could_not_check for item in items))
                self.assertEqual(
                    {item.where for item in items},
                    {
                        "citusdata/citus@main:.github/ci-versions.json",
                        "citusdata/citus@release-15.0:.github/ci-versions.json",
                    },
                )
                self.assertTrue(
                    all("the-process commit SHA" in item.what for item in items)
                )

    def test_devcontainer_drift_is_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.files[("citusdata/citus", ".devcontainer/Dockerfile", "main")] = (
            "RUN MAKEFLAGS='-j' pgenv build 17.7\n"
            "RUN MAKEFLAGS='-j' pgenv build 18.3\n"
            "RUN pgenv switch 18.3\n"
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)
        self.assertEqual(items[0].category, "Devcontainer")
        self.assertIn("18.7", items[0].expected)
        self.assertIn("18.3", items[0].found)

    def test_missing_patch_from_docker_is_not_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.tags["citusdata/citus"].append("v15.0.1")
        http.responses[drift.PGXN_CITUS_URL] = (200, json.dumps({"version": "15.0.1"}))
        http.responses[drift.APT_PACKAGES_INDEX_URL] = (
            200,
            http.responses[drift.APT_PACKAGES_INDEX_URL][1]
            + "\nPackage: postgresql-17-citus-15.0\nVersion: 15.0.1.citus-1\n"
            + "\nPackage: postgresql-18-citus-15.0\nVersion: 15.0.1.citus-1\n"
            + "\nPackage: postgresql-19-citus-15.0\nVersion: 15.0.1.citus-1\n",
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(items, [])

    def test_newer_major_is_flagged_as_manual_docker_pr(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.files[("citusdata/docker", "Dockerfile", "master")] = (
            "FROM postgres:18.7\n"
            "ARG VERSION=14.4.0\n"
            "ENV CITUS_VERSION=${VERSION}.citus-1\n"
        )
        client.tags["citusdata/docker"] = ["v14.4.0"]
        http.responses[drift.DOCKER_HUB_TAG_URL.format(tag="14.4.0")] = (
            200,
            '{"name": "14.4.0"}',
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)
        self.assertEqual(items[0].category, "Docker")
        self.assertIn("needs a manual Docker PR", items[0].expected)

    def test_prerelease_docker_version_is_flagged_without_crashing(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.files[("citusdata/docker", "Dockerfile", "master")] = (
            "FROM postgres:18.7\n"
            "ARG VERSION=15.0.0-rc.1\n"
            "ENV CITUS_VERSION=${VERSION}.citus-1\n"
        )
        client.tags["citusdata/docker"] = []
        http.responses[drift.APT_PACKAGES_INDEX_URL] = (
            200,
            http.responses[drift.APT_PACKAGES_INDEX_URL][1]
            + "\nPackage: postgresql-18-citus-15.0\nVersion: 15.0.0-rc.1.citus-2\n",
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)
        self.assertEqual(items[0].what, "Docker Citus minor version")
        self.assertEqual(items[0].found, "15.0.0-rc.1")

    def test_docker_minor_revision_hub_tag_git_tag_and_readme_drift(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.tags["citusdata/citus"].append("v15.1.0")
        client.tags["citusdata/docker"] = []
        client.files[("citusdata/docker", "README.md", "master")] = (
            "By default uses PostgreSQL 18.6.\n"
        )
        http.responses[drift.PGXN_CITUS_URL] = (200, json.dumps({"version": "15.1.0"}))
        http.responses[drift.DOCKER_HUB_TAG_URL.format(tag="15.0.0")] = (404, "")
        http.responses[drift.APT_PACKAGES_INDEX_URL] = (
            200,
            http.responses[drift.APT_PACKAGES_INDEX_URL][1]
            + "\nPackage: postgresql-18-citus-15.0\nVersion: 15.0.0.citus-2\n"
            + "\nPackage: postgresql-17-citus-15.1\nVersion: 15.1.0.citus-1\n"
            + "\nPackage: postgresql-18-citus-15.1\nVersion: 15.1.0.citus-1\n"
            + "\nPackage: postgresql-19-citus-15.1\nVersion: 15.1.0.citus-1\n",
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 5)
        self.assertTrue(all(not item.could_not_check for item in items))
        whats = {item.what for item in items}
        self.assertEqual(
            whats,
            {
                "Docker Citus minor version",
                "Docker Citus package revision",
                "Docker Hub image tag",
                "Docker git tag",
                "Docker README default PostgreSQL version",
            },
        )

    def test_missing_packagecloud_package_is_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        http.responses[drift.APT_PACKAGES_INDEX_URL] = (
            200,
            "\n".join(
                [
                    "Package: postgresql-17-citus-15.0",
                    "Version: 15.0.0.citus-1",
                    "",
                    "Package: postgresql-18-citus-15.0",
                    "Version: 15.0.0.citus-1",
                    "",
                    "Package: postgresql-19-citus-15.0",
                    "Version: 15.0.0.citus-1",
                    "",
                    "Package: postgresql-16-citus-14.4",
                    "Version: 14.4.0.citus-1",
                    "",
                ]
            ),
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)
        self.assertEqual(items[0].category, "Packages")
        self.assertIn("14.4.1", items[0].what)

    def test_default_http_get_returns_404_and_wraps_transport_errors(self):
        err_404 = urllib.error.HTTPError("https://x", 404, "Not Found", {}, None)
        with mock.patch("urllib.request.urlopen", side_effect=err_404):
            self.assertEqual(drift.default_http_get("https://x"), (404, ""))

        err_500 = urllib.error.HTTPError("https://x", 500, "Server Error", {}, None)
        with mock.patch("urllib.request.urlopen", side_effect=err_500):
            with self.assertRaises(drift.HttpFetchError):
                drift.default_http_get("https://x")

        with mock.patch(
            "urllib.request.urlopen", side_effect=http.client.IncompleteRead(b"part")
        ):
            with self.assertRaises(drift.HttpFetchError):
                drift.default_http_get("https://x")

    def test_tools_pin_behind_and_upgrade_from_behind_are_flagged(self):
        client = FakeDriftClient()
        http = FakeHttp()
        client.files[
            ("citusdata/packaging", ".github/actions/setup-tools/action.yml", "develop")
        ] = "uses: citusdata/tools/.github/actions/setup-tools@v0.8.40\n"
        master_versions = json.loads(
            client.files[("citusdata/the-process", "versions.json", SHA_MASTER)]
        )
        master_versions["upgrade_from"] = {
            "17": ["v13.6.0", "v13.6.0_rc1"],
            "18": ["v14.2.0"],
        }
        client.files[("citusdata/the-process", "versions.json", SHA_MASTER)] = (
            json.dumps(master_versions)
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 3)
        self.assertTrue(all(not item.could_not_check for item in items))
        self.assertEqual(
            {item.category for item in items}, {"Tools", "the-process upgrade_from"}
        )
        upgrade_items = [
            item for item in items if item.category == "the-process upgrade_from"
        ]
        self.assertEqual(
            {item.found for item in upgrade_items}, {"v13.6.0_rc1", "v14.2.0"}
        )

    def test_upgrade_from_allows_older_minor_baseline_when_newest_minor_present(self):
        client = FakeDriftClient()
        http = FakeHttp()
        master_versions = json.loads(
            client.files[("citusdata/the-process", "versions.json", SHA_MASTER)]
        )
        master_versions["upgrade_from"] = {
            "17": ["v11.3.0", "v13.5.0", "v13.6.0"],
            "18": ["v14.4.0"],
        }
        client.files[("citusdata/the-process", "versions.json", SHA_MASTER)] = (
            json.dumps(master_versions)
        )

        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(items, [])

    def test_dry_run_prints_report_without_mutating_issues(self):
        client = FakeDriftClient()
        http = FakeHttp()
        http.responses[drift.PGXN_CITUS_URL] = (200, json.dumps({"version": "14.4.1"}))
        items = drift.run_all_checks(client, http_get=http)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0].could_not_check)

        buf = io.StringIO()
        with redirect_stdout(buf):
            result = drift.sync_drift_issue(
                client, "citusdata/citus", items, dry_run=True
            )

        self.assertEqual(result["action"], "dry_run_report")
        self.assertEqual(client.created_issues, [])
        self.assertEqual(client.updated_issues, [])
        self.assertIn(drift.ISSUE_TITLE, buf.getvalue())
        self.assertIn("PGXN", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
