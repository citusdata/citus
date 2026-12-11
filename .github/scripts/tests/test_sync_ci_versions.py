"""Scenario tests for CI version sync and security-branch routing."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import sync_ci_versions  # noqa: E402

CITUS = "citusdata/citus"
THE_PROCESS = "citusdata/the-process"
CI_VERSIONS = ".github/ci-versions.json"
DEVCONTAINER = ".devcontainer/Dockerfile"
OLD_SHA = "68a2654184b1eb8a8ebe4b4b231108676e31de42"
NEW_SHA = "abcdef1234567890abcdef1234567890abcdef12"
NEXT_SHA = "fedcba0987654321fedcba0987654321fedcba09"

SAMPLE_DOCKERFILE = (
    "FROM base AS pg17\n"
    'RUN MAKEFLAGS="-j $(nproc)" pgenv build 17.12\n'
    "FROM base AS pg18\n"
    'RUN MAKEFLAGS="-j $(nproc)" pgenv build 18.7\n'
    "RUN pgenv switch 18.7\n"
)


def _branch_config(
    line="master",
    sha=OLD_SHA,
    image_suffix="-v68a2654",
    postgres=None,
    default_pg_major="18",
    upgrade_test_pg=None,
    tools_version="0.8.33",
):
    return {
        "the_process_branch": line,
        "the_process_sha": sha,
        "image_suffix": image_suffix,
        "postgres": postgres or {"17": "17.12", "18": "18.7", "19": "19.0"},
        "default_pg_major": default_pg_major,
        "upgrade_test_pg": (
            upgrade_test_pg if upgrade_test_pg is not None else ["17", "18"]
        ),
        "style_checker_tools_version": tools_version,
    }


def _the_process_versions(
    line="master",
    postgres=None,
    default_pg_major="18",
    upgrade_test_pg=None,
    tools_version="0.8.33",
):
    return {
        "line": line,
        "postgres": postgres or {"17": "17.13", "18": "18.8", "19": "19.1"},
        "default_pg_major": default_pg_major,
        "upgrade_test_pg": (
            upgrade_test_pg if upgrade_test_pg is not None else ["17", "18"]
        ),
        "upgrade_from": {"17": ["v13.4.0"], "18": ["v14.2.0"]},
        "style_checker_tools_version": tools_version,
    }


class _FakeGitHubClient:
    def __init__(self, files=None, branches=None, open_prs=None, compare_results=None):
        self.files = files or {}
        self.branches = branches or {}
        self.open_prs = list(open_prs or [])
        self.compare_results = compare_results or {}
        self.created_prs = []
        self.updated_prs = []
        self._next_pr_number = (
            max((pr.get("number", 0) for pr in self.open_prs), default=0) + 1
        )

    def fetch_file(self, repo, file_path, ref):
        return self.files.get((repo, file_path, ref))

    def list_branches(self, repo):
        return list(self.branches.get(repo, []))

    def compare_commits(self, repo, base_sha, head_sha):
        return self.compare_results[(repo, base_sha, head_sha)]

    def list_open_prs(self, repo, head_branch, base_branch=None):
        return [
            pr
            for pr in self.open_prs
            if pr["head"]["ref"] == head_branch
            and (not base_branch or pr["base"]["ref"] == base_branch)
        ]

    def create_pull_request(self, repo, head, base, title, body):
        pr = {
            "number": self._next_pr_number,
            "repo": repo,
            "head": {"ref": head},
            "base": {"ref": base},
            "title": title,
            "body": body,
        }
        self._next_pr_number += 1
        self.created_prs.append(pr)
        self.open_prs.append(pr)
        return pr

    def update_pull_request(self, repo, pr_number, title, body):
        for pr in self.open_prs:
            if pr.get("number") == pr_number:
                pr["title"] = title
                pr["body"] = body
                self.updated_prs.append(
                    {"number": pr_number, "title": title, "body": body}
                )
                return pr
        raise AssertionError(f"PR #{pr_number} not found")


def _git(repo_dir, *args):
    repo = Path(repo_dir)
    cmd = (
        ["git", "-C", str(repo), *args]
        if (repo / ".git").exists()
        else ["git", "--git-dir", str(repo), *args]
    )
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
    ).stdout


def _commit_as(repo_dir, name, email, files, message):
    for rel_path, text in files.items():
        full_path = Path(repo_dir) / rel_path
        full_path.parent.mkdir(parents=True, exist_ok=True)
        full_path.write_text(text, encoding="utf-8", newline="\n")
    _git(repo_dir, "add", *files.keys())
    _git(
        repo_dir,
        "-c",
        f"user.name={name}",
        "-c",
        f"user.email={email}",
        "commit",
        "-m",
        message,
    )
    return _git(repo_dir, "rev-parse", "HEAD").strip()


def _setup_git_repo(tmpdir, base_branch, config, dockerfile=None):
    origin = Path(tmpdir) / "origin.git"
    seed = Path(tmpdir) / "seed"
    subprocess.run(
        ["git", "init", "--bare", str(origin)], check=True, capture_output=True
    )
    subprocess.run(
        ["git", "init", "-b", base_branch, str(seed)], check=True, capture_output=True
    )
    _git(seed, "remote", "add", "origin", str(origin))
    initial_files = {CI_VERSIONS: json.dumps(config, indent=2) + "\n"}
    if dockerfile is not None:
        initial_files[DEVCONTAINER] = dockerfile
    _commit_as(seed, "Maintainer", "maintainer@example.com", initial_files, "Initial")
    _git(seed, "push", "origin", f"HEAD:refs/heads/{base_branch}")
    return origin


def _clone_branch(origin, dest, branch):
    subprocess.run(
        [
            "git",
            "clone",
            "--no-local",
            "--depth",
            "1",
            "--branch",
            branch,
            str(origin),
            str(dest),
        ],
        check=True,
        capture_output=True,
    )
    return Path(dest)


def _apply_in_clone(
    client, origin, work_dir, dispatch, versions, base_branch="main", checkout=None
):
    branch = checkout or base_branch
    clone = _clone_branch(origin, work_dir, branch)
    target = {"mode": "sync_pr", "base_branch": base_branch, "checkout_branch": branch}
    return sync_ci_versions.apply_sync_target(
        client, CITUS, clone, dispatch, target, versions=versions
    )


class SyncCiVersionsTests(unittest.TestCase):
    def test_release_sync_creates_branch_and_pr_for_each_matching_branch(self):
        versions = _the_process_versions(
            line="release-14", upgrade_test_pg=["17", "18"]
        )
        client = _FakeGitHubClient(
            files={
                (THE_PROCESS, "versions.json", NEW_SHA): json.dumps(versions),
                (CITUS, CI_VERSIONS, "release-14.0"): json.dumps(
                    _branch_config(line="release-14")
                ),
                (CITUS, CI_VERSIONS, "release-14.1"): json.dumps(
                    _branch_config(line="release-14")
                ),
            },
            branches={CITUS: ["release-14.0", "release-14.1"]},
            compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): "ahead"},
        )
        inspected = []
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "release-14", NEW_SHA, "-vabcdef1"
        )

        plan = sync_ci_versions.discover_sync_targets(
            client, CITUS, dispatch, inspect_image=inspected.append
        )

        self.assertEqual(
            [t["base_branch"] for t in plan["targets"]],
            ["release-14.1", "release-14.0"],
        )
        self.assertEqual(plan["targets"][0]["mode"], "sync_pr")
        self.assertEqual(plan["targets"][0]["checkout_branch"], "release-14.1")
        self.assertIn(
            "ghcr.io/citusdata/pgupgradetester:17.13-18.8-19.1-vabcdef1", inspected
        )
        self.assertIn("ghcr.io/citusdata/citusupgradetester:18.8-vabcdef1", inspected)
        self.assertIn("ghcr.io/citusdata/stylechecker:0.8.33-vabcdef1", inspected)

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(
                tmpdir, "release-14.1", _branch_config(line="release-14")
            )
            work = _clone_branch(origin, Path(tmpdir) / "work", "release-14.1")
            outputs = sync_ci_versions.apply_sync_target(
                client, CITUS, work, dispatch, plan["targets"][0], versions=versions
            )

            pushed = json.loads(
                _git(
                    origin,
                    "show",
                    f"automation/ci-versions-release-14.1:{CI_VERSIONS}",
                )
            )

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(len(client.created_prs), 1)
        self.assertEqual(
            client.created_prs[0]["head"]["ref"], "automation/ci-versions-release-14.1"
        )
        self.assertEqual(pushed["image_suffix"], "-vabcdef1")
        self.assertEqual(pushed["upgrade_test_pg"], ["17", "18"])
        self.assertEqual(
            pushed["postgres"], {"17": "17.13", "18": "18.8", "19": "19.1"}
        )

    def test_human_edits_on_open_sync_pr_survive_newer_event(self):
        pr_branch = "automation/ci-versions-main"
        first_versions = _the_process_versions(
            postgres={"17": "17.13", "18": "18.8", "19": "19.1"}
        )
        second_versions = _the_process_versions(
            postgres={"17": "17.14", "18": "18.9", "19": "19.2"}
        )
        base_config = _branch_config()
        client = _FakeGitHubClient(
            files={
                (THE_PROCESS, "versions.json", NEW_SHA): json.dumps(first_versions),
                (THE_PROCESS, "versions.json", NEXT_SHA): json.dumps(second_versions),
                (CITUS, CI_VERSIONS, "main"): json.dumps(base_config),
            },
            branches={CITUS: ["main"]},
            compare_results={
                (THE_PROCESS, OLD_SHA, NEW_SHA): "ahead",
                (THE_PROCESS, OLD_SHA, NEXT_SHA): "ahead",
                (THE_PROCESS, NEW_SHA, NEXT_SHA): "ahead",
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(
                tmpdir, "main", base_config, dockerfile=SAMPLE_DOCKERFILE
            )
            first_dispatch = sync_ci_versions.validate_dispatch_inputs(
                sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
            )
            first_plan = sync_ci_versions.discover_sync_targets(
                client, CITUS, first_dispatch, inspect_image=lambda _: None
            )
            work1 = _clone_branch(origin, Path(tmpdir) / "work1", "main")
            sync_ci_versions.apply_sync_target(
                client,
                CITUS,
                work1,
                first_dispatch,
                first_plan["targets"][0],
                versions=first_versions,
            )

            human_clone = _clone_branch(origin, Path(tmpdir) / "human", pr_branch)
            edited_dockerfile = (human_clone / DEVCONTAINER).read_text(
                encoding="utf-8"
            ) + "RUN apt-get install -y gdb\n"
            human_sha = _commit_as(
                human_clone,
                "Alice",
                "alice@example.com",
                {
                    "src/backend/fix.c": "/* PG 19 compatibility fix */\n",
                    DEVCONTAINER: edited_dockerfile,
                },
                "Fix PG 19 build failure and install gdb in devcontainer",
            )
            _git(human_clone, "push", "origin", f"HEAD:refs/heads/{pr_branch}")

            second_dispatch = sync_ci_versions.validate_dispatch_inputs(
                sync_ci_versions.EVENT_IMAGES_READY, "master", NEXT_SHA, "-vfedcba0"
            )
            second_plan = sync_ci_versions.discover_sync_targets(
                client, CITUS, second_dispatch, inspect_image=lambda _: None
            )
            self.assertEqual(second_plan["targets"][0]["mode"], "sync_pr")
            self.assertEqual(second_plan["targets"][0]["checkout_branch"], pr_branch)

            work2 = _clone_branch(origin, Path(tmpdir) / "work2", pr_branch)
            outputs = sync_ci_versions.apply_sync_target(
                client,
                CITUS,
                work2,
                second_dispatch,
                second_plan["targets"][0],
                versions=second_versions,
            )

            ancestors = _git(origin, "rev-list", pr_branch).splitlines()
            fix_content = _git(origin, "show", f"{pr_branch}:src/backend/fix.c")
            synced_config = json.loads(
                _git(origin, "show", f"{pr_branch}:{CI_VERSIONS}")
            )
            synced_dockerfile = _git(origin, "show", f"{pr_branch}:{DEVCONTAINER}")

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(len(client.created_prs), 1)
        self.assertIn(human_sha, ancestors)
        self.assertEqual(fix_content, "/* PG 19 compatibility fix */\n")
        self.assertEqual(synced_config["the_process_sha"], NEXT_SHA)
        self.assertEqual(synced_config["image_suffix"], "-vfedcba0")
        self.assertEqual(
            synced_config["postgres"], {"17": "17.14", "18": "18.9", "19": "19.2"}
        )
        self.assertIn("RUN apt-get install -y gdb\n", synced_dockerfile)
        self.assertIn("pgenv build 17.14", synced_dockerfile)
        self.assertIn("pgenv build 18.9", synced_dockerfile)
        self.assertIn("pgenv switch 18.9", synced_dockerfile)

    def test_updating_open_sync_pr_refreshes_title_and_body(self):
        pr_branch = "automation/ci-versions-main"
        first_versions = _the_process_versions(
            postgres={"17": "17.13", "18": "18.8", "19": "19.1"}
        )
        second_versions = _the_process_versions(
            postgres={"17": "17.14", "18": "18.9", "19": "19.2"}
        )
        base_config = _branch_config()
        client = _FakeGitHubClient(
            files={(CITUS, CI_VERSIONS, "main"): json.dumps(base_config)},
            compare_results={
                (THE_PROCESS, OLD_SHA, NEW_SHA): "ahead",
                (THE_PROCESS, OLD_SHA, NEXT_SHA): "ahead",
                (THE_PROCESS, NEW_SHA, NEXT_SHA): "ahead",
            },
        )
        first_dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )
        second_dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEXT_SHA, "-vfedcba0"
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, "main", base_config)
            _apply_in_clone(
                client, origin, Path(tmpdir) / "work1", first_dispatch, first_versions
            )
            self.assertEqual(
                client.open_prs[0]["title"],
                "Sync CI versions to the-process@abcdef1 (main)",
            )
            self.assertIn(NEW_SHA, client.open_prs[0]["body"])
            self.assertEqual(client.updated_prs, [])

            outputs = _apply_in_clone(
                client,
                origin,
                Path(tmpdir) / "work2",
                second_dispatch,
                second_versions,
                checkout=pr_branch,
            )

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(len(client.created_prs), 1)
        self.assertEqual(len(client.updated_prs), 1)
        self.assertEqual(client.updated_prs[0]["number"], 1)
        self.assertEqual(
            client.open_prs[0]["title"],
            "Sync CI versions to the-process@fedcba0 (main)",
        )
        self.assertIn(NEXT_SHA, client.open_prs[0]["body"])
        self.assertIn("-vfedcba0", client.open_prs[0]["body"])

    def test_second_event_with_no_changes_makes_no_commit(self):
        pr_branch = "automation/ci-versions-main"
        versions = _the_process_versions(
            postgres={"17": "17.13", "18": "18.8", "19": "19.1"}
        )
        base_config = _branch_config()
        client = _FakeGitHubClient(
            files={(CITUS, CI_VERSIONS, "main"): json.dumps(base_config)},
            compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): "ahead"},
        )
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(
                tmpdir, "main", base_config, dockerfile=SAMPLE_DOCKERFILE
            )
            _apply_in_clone(client, origin, Path(tmpdir) / "work1", dispatch, versions)
            tip_before = _git(origin, "rev-parse", pr_branch).strip()

            replay_outputs = _apply_in_clone(
                client,
                origin,
                Path(tmpdir) / "work2",
                dispatch,
                versions,
                checkout=pr_branch,
            )
            tip_after = _git(origin, "rev-parse", pr_branch).strip()

        self.assertEqual(replay_outputs["changed"], "false")
        self.assertEqual(tip_before, tip_after)
        self.assertEqual(client.updated_prs, [])

    def test_stale_branch_without_open_pr_is_replaced_and_opens_pr(self):
        pr_branch = "automation/ci-versions-main"
        versions = _the_process_versions(
            postgres={"17": "17.13", "18": "18.8", "19": "19.1"}
        )
        base_config = _branch_config()
        client = _FakeGitHubClient(
            compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): "ahead"}
        )
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, "main", base_config)
            stale_clone = _clone_branch(origin, Path(tmpdir) / "stale", "main")
            stale_sha = _commit_as(
                stale_clone,
                "Old Sync",
                "old@example.com",
                {"stale.txt": "leftover from closed PR\n"},
                "Stale closed-PR commit",
            )
            _git(stale_clone, "push", "origin", f"HEAD:refs/heads/{pr_branch}")

            outputs = _apply_in_clone(
                client, origin, Path(tmpdir) / "work", dispatch, versions
            )
            ancestors = _git(origin, "rev-list", pr_branch).splitlines()
            pushed = json.loads(_git(origin, "show", f"{pr_branch}:{CI_VERSIONS}"))

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(len(client.created_prs), 1)
        self.assertNotIn(stale_sha, ancestors)
        self.assertEqual(pushed["the_process_sha"], NEW_SHA)
        self.assertEqual(pushed["image_suffix"], "-vabcdef1")

    def test_branches_tracking_another_line_are_skipped(self):
        client = _FakeGitHubClient(
            files={
                (THE_PROCESS, "versions.json", NEW_SHA): json.dumps(
                    _the_process_versions(line="master")
                ),
                (CITUS, CI_VERSIONS, "main"): json.dumps(_branch_config(line="master")),
                (CITUS, CI_VERSIONS, "release-14.0"): json.dumps(
                    _branch_config(line="release-14")
                ),
            },
            branches={CITUS: ["main", "release-14.0", "release-12.1", "feature/other"]},
        )
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )

        plan = sync_ci_versions.discover_sync_targets(
            client, CITUS, dispatch, inspect_image=lambda _: None
        )

        self.assertEqual([t["base_branch"] for t in plan["targets"]], ["main"])

    def test_going_backwards_is_refused(self):
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )
        target = {
            "mode": "sync_pr",
            "base_branch": "main",
            "checkout_branch": "main",
        }
        versions = _the_process_versions()

        for status in ("behind", "diverged"):
            with self.subTest(compare_status=status):
                client = _FakeGitHubClient(
                    compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): status}
                )
                with tempfile.TemporaryDirectory() as tmpdir:
                    origin = _setup_git_repo(tmpdir, "main", _branch_config())
                    work = _clone_branch(origin, Path(tmpdir) / "work", "main")
                    with self.assertRaises(ValueError):
                        sync_ci_versions.apply_sync_target(
                            client, CITUS, work, dispatch, target, versions=versions
                        )

        pr_branch = "automation/ci-versions-main"
        base_config = _branch_config()
        open_pr_client = _FakeGitHubClient(
            files={(CITUS, CI_VERSIONS, "main"): json.dumps(base_config)},
            open_prs=[
                {"number": 42, "head": {"ref": pr_branch}, "base": {"ref": "main"}}
            ],
            compare_results={
                (THE_PROCESS, OLD_SHA, NEW_SHA): "ahead",
                (THE_PROCESS, NEXT_SHA, NEW_SHA): "behind",
            },
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, "main", base_config)
            seed_pr = _clone_branch(origin, Path(tmpdir) / "seed_pr", "main")
            _commit_as(
                seed_pr,
                sync_ci_versions.BOT_GIT_NAME,
                sync_ci_versions.BOT_GIT_EMAIL,
                {
                    CI_VERSIONS: json.dumps(
                        _branch_config(sha=NEXT_SHA, image_suffix="-vfedcba0"), indent=2
                    )
                    + "\n"
                },
                "Sync CI versions to newer commit",
            )
            _git(seed_pr, "push", "origin", f"HEAD:refs/heads/{pr_branch}")

            work = _clone_branch(origin, Path(tmpdir) / "work", pr_branch)
            with self.assertRaises(ValueError):
                sync_ci_versions.apply_sync_target(
                    open_pr_client,
                    CITUS,
                    work,
                    dispatch,
                    {
                        "mode": "sync_pr",
                        "base_branch": "main",
                        "checkout_branch": pr_branch,
                    },
                    versions=versions,
                )

    def test_pg_major_change_is_refused(self):
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )
        target = {
            "mode": "sync_pr",
            "base_branch": "main",
            "checkout_branch": "main",
        }
        major_change = _the_process_versions(
            postgres={"18": "18.8", "19": "19.1", "20": "20.0"},
            upgrade_test_pg=["18"],
        )
        client = _FakeGitHubClient(
            compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): "ahead"}
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, "main", _branch_config())
            work = _clone_branch(origin, Path(tmpdir) / "work", "main")
            with self.assertRaisesRegex(ValueError, "manual PR"):
                sync_ci_versions.apply_sync_target(
                    client, CITUS, work, dispatch, target, versions=major_change
                )

    def test_missing_image_stops_sync(self):
        missing = "ghcr.io/citusdata/failtester:18.8-vabcdef1"
        failed = subprocess.CompletedProcess(
            args=["docker", "buildx", "imagetools", "inspect", missing],
            returncode=1,
            stdout="",
            stderr="not found",
        )
        with mock.patch("subprocess.run", return_value=failed):
            with self.assertRaisesRegex(RuntimeError, missing):
                sync_ci_versions.verify_images_exist([missing])

    def test_devcontainer_pgenv_lines_are_updated(self):
        updated = sync_ci_versions.update_devcontainer_dockerfile(
            SAMPLE_DOCKERFILE,
            {"17": "17.13", "18": "18.8", "19": "19.1"},
            default_pg_major="18",
        )
        self.assertIn("pgenv build 17.13", updated)
        self.assertIn("pgenv build 18.8", updated)
        self.assertIn("pgenv switch 18.8", updated)

        unbuilt_default = sync_ci_versions.update_devcontainer_dockerfile(
            SAMPLE_DOCKERFILE,
            {"17": "17.13", "18": "18.8", "19": "19.1"},
            default_pg_major="19",
        )
        self.assertIn("pgenv switch 18.8", unbuilt_default)

    def test_open_security_pr_with_container_only_changes_gets_direct_update(self):
        security_branch = sync_ci_versions.SECURITY_SYNC_BRANCH
        same_versions = _the_process_versions(
            postgres={"17": "17.12", "18": "18.7", "19": "19.0"},
            upgrade_test_pg=["17", "18"],
        )
        main_config = _branch_config()
        security_config = _branch_config(image_suffix="-dev-1111111")
        client = _FakeGitHubClient(
            files={
                (THE_PROCESS, "versions.json", NEW_SHA): json.dumps(same_versions),
                (CITUS, CI_VERSIONS, "main"): json.dumps(main_config),
                (CITUS, CI_VERSIONS, security_branch): json.dumps(security_config),
            },
            branches={CITUS: ["main", security_branch]},
            open_prs=[{"head": {"ref": security_branch}, "base": {"ref": "main"}}],
            compare_results={(THE_PROCESS, OLD_SHA, NEW_SHA): "ahead"},
        )
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_IMAGES_READY, "master", NEW_SHA, "-vabcdef1"
        )

        plan = sync_ci_versions.discover_sync_targets(
            client, CITUS, dispatch, inspect_image=lambda _: None
        )
        self.assertEqual(
            plan["targets"],
            [
                {
                    "mode": "direct_security_sync",
                    "base_branch": "main",
                    "checkout_branch": security_branch,
                }
            ],
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, security_branch, security_config)
            work = _clone_branch(origin, Path(tmpdir) / "work", security_branch)
            outputs = sync_ci_versions.apply_sync_target(
                client, CITUS, work, dispatch, plan["targets"][0], same_versions
            )
            pushed = json.loads(
                _git(origin, "show", f"{security_branch}:{CI_VERSIONS}")
            )

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(client.created_prs, [])
        self.assertEqual(pushed["the_process_sha"], NEW_SHA)
        self.assertEqual(pushed["image_suffix"], "-vabcdef1")

        # Changing upgrade_test_pg opens a normal sync PR instead of routing.
        changed_upgrade = _the_process_versions(
            postgres={"17": "17.12", "18": "18.7", "19": "19.0"},
            upgrade_test_pg=["18"],
        )
        client.files[(THE_PROCESS, "versions.json", NEW_SHA)] = json.dumps(
            changed_upgrade
        )
        plan_after_change = sync_ci_versions.discover_sync_targets(
            client, CITUS, dispatch, inspect_image=lambda _: None
        )
        self.assertEqual(plan_after_change["targets"][0]["mode"], "sync_pr")
        self.assertEqual(plan_after_change["targets"][0]["checkout_branch"], "main")

    def test_branch_sync_updates_only_image_suffix_on_security_branch(self):
        security_branch = sync_ci_versions.SECURITY_SYNC_BRANCH
        with self.assertRaises(ValueError):
            sync_ci_versions.validate_dispatch_inputs(
                sync_ci_versions.EVENT_BRANCH_SYNC,
                "master",
                NEW_SHA,
                "-dev-abcdef1",
                target_branch="main",
            )

        security_config = _branch_config(sha=OLD_SHA, image_suffix="-v68a2654")
        client = _FakeGitHubClient(
            files={(CITUS, CI_VERSIONS, security_branch): json.dumps(security_config)},
            open_prs=[{"head": {"ref": security_branch}, "base": {"ref": "main"}}],
            compare_results={
                (THE_PROCESS, OLD_SHA, NEW_SHA): "ahead",
                (THE_PROCESS, NEXT_SHA, NEW_SHA): "diverged",
            },
        )
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_BRANCH_SYNC,
            "master",
            NEW_SHA,
            "-dev-abcdef1",
            target_branch=security_branch,
        )

        plan = sync_ci_versions.discover_sync_targets(client, CITUS, dispatch)
        self.assertEqual(
            plan["targets"],
            [
                {
                    "mode": "direct_dev_sync",
                    "base_branch": "main",
                    "checkout_branch": security_branch,
                }
            ],
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            origin = _setup_git_repo(tmpdir, security_branch, security_config)
            work = _clone_branch(origin, Path(tmpdir) / "work", security_branch)
            outputs = sync_ci_versions.apply_sync_target(
                client, CITUS, work, dispatch, plan["targets"][0]
            )
            pushed = json.loads(
                _git(origin, "show", f"{security_branch}:{CI_VERSIONS}")
            )

            # A late dev build must not overwrite a newer merged release suffix.
            _commit_as(
                work,
                sync_ci_versions.BOT_GIT_NAME,
                sync_ci_versions.BOT_GIT_EMAIL,
                {
                    CI_VERSIONS: json.dumps(
                        _branch_config(sha=NEXT_SHA, image_suffix="-vfedcba0"), indent=2
                    )
                    + "\n"
                },
                "Sync release suffix onto security branch",
            )
            _git(work, "push", "origin", f"HEAD:refs/heads/{security_branch}")
            tip_after_release = _git(origin, "rev-parse", security_branch).strip()

            late_work = _clone_branch(
                origin, Path(tmpdir) / "late_work", security_branch
            )
            late_outputs = sync_ci_versions.apply_sync_target(
                client, CITUS, late_work, dispatch, plan["targets"][0]
            )
            after_late = json.loads(
                _git(origin, "show", f"{security_branch}:{CI_VERSIONS}")
            )
            tip_after_late = _git(origin, "rev-parse", security_branch).strip()

        self.assertEqual(outputs["changed"], "true")
        self.assertEqual(client.created_prs, [])
        self.assertEqual(pushed["image_suffix"], "-dev-abcdef1")
        self.assertEqual(pushed["the_process_sha"], OLD_SHA)
        self.assertEqual(late_outputs["changed"], "false")
        self.assertEqual(tip_after_release, tip_after_late)
        self.assertEqual(after_late["image_suffix"], "-vfedcba0")

    def test_branch_sync_without_open_security_pr_does_nothing(self):
        dispatch = sync_ci_versions.validate_dispatch_inputs(
            sync_ci_versions.EVENT_BRANCH_SYNC,
            "master",
            NEW_SHA,
            "-dev-abcdef1",
            target_branch=sync_ci_versions.SECURITY_SYNC_BRANCH,
        )
        plan = sync_ci_versions.discover_sync_targets(
            _FakeGitHubClient(open_prs=[]), CITUS, dispatch
        )
        self.assertEqual(plan["targets"], [])


if __name__ == "__main__":
    unittest.main()
