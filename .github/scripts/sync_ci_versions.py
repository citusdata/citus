"""Sync .github/ci-versions.json and .devcontainer/Dockerfile from the-process."""

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import ci_versions  # noqa: E402
import github_api  # noqa: E402

THE_PROCESS_REPO = "citusdata/the-process"
CI_VERSIONS_PATH = ".github/ci-versions.json"
DEVCONTAINER_DOCKERFILE_PATH = ".devcontainer/Dockerfile"
EVENT_IMAGES_READY = "citus-ci-images-ready"
EVENT_BRANCH_SYNC = "citus-ci-branch-sync"
SECURITY_SYNC_BRANCH = "automation/dependency-security-sync"
PR_BRANCH_PREFIX = "automation/ci-versions-"
BOT_GIT_NAME = "citus-bot"
BOT_GIT_EMAIL = "citus-bot@users.noreply.github.com"

CITUS_SYNC_BRANCH_RE = re.compile(r"\A(main|release-[0-9]+\.[0-9]+)\Z")
PGENV_BUILD_RE = re.compile(
    r"(pgenv build )([0-9]+)(?:\.[0-9]+|(?:alpha|beta|rc)[0-9]+)(?=\s|$)"
)
PGENV_SWITCH_RE = re.compile(
    r"(pgenv switch )([0-9]+)(?:\.[0-9]+|(?:alpha|beta|rc)[0-9]+)(?=\s|$)"
)


def validate_dispatch_inputs(event_type, line, sha, tag_suffix, target_branch=""):
    """Check dispatch event type, required inputs, and target-branch rules."""
    event_type = event_type.strip()
    line = line.strip()
    sha = sha.strip()
    tag_suffix = tag_suffix.strip()
    target_branch = target_branch.strip()
    if event_type not in (EVENT_IMAGES_READY, EVENT_BRANCH_SYNC):
        raise ValueError(f"Unsupported event_type: {event_type!r}")
    for field_name, value in (("line", line), ("sha", sha), ("tag_suffix", tag_suffix)):
        if not value:
            raise ValueError(f"Missing required dispatch input: {field_name}")
    if event_type == EVENT_IMAGES_READY:
        if not tag_suffix.startswith("-v"):
            raise ValueError(
                f"{EVENT_IMAGES_READY} expects a '-v' tag_suffix, got {tag_suffix!r}"
            )
        if target_branch:
            raise ValueError(
                f"{EVENT_IMAGES_READY} does not accept target_branch "
                f"({target_branch!r})"
            )
    else:
        if not tag_suffix.startswith("-dev-"):
            raise ValueError(
                f"{EVENT_BRANCH_SYNC} expects a '-dev-' tag_suffix, got {tag_suffix!r}"
            )
        if target_branch != SECURITY_SYNC_BRANCH:
            raise ValueError(
                f"{EVENT_BRANCH_SYNC} only allows target_branch "
                f"{SECURITY_SYNC_BRANCH!r}, got {target_branch!r}"
            )
    return {
        "event_type": event_type,
        "line": line,
        "sha": sha,
        "short_sha": sha[:7],
        "tag_suffix": tag_suffix,
        "target_branch": target_branch,
    }


def required_ghcr_images(versions, tag_suffix):
    """Return every GHCR image tag that must exist before syncing a release."""
    postgres = versions["postgres"]
    majors = sorted(postgres, key=int)
    images = [
        f"ghcr.io/citusdata/{image_name}:{postgres[major]}{tag_suffix}"
        for major in majors
        for image_name in ("extbuilder", "exttester", "failtester")
    ]
    joined_versions = "-".join(postgres[major] for major in majors)
    images.append(f"ghcr.io/citusdata/pgupgradetester:{joined_versions}{tag_suffix}")
    for major in sorted(versions.get("upgrade_test_pg", []), key=int):
        images.append(
            f"ghcr.io/citusdata/citusupgradetester:{postgres[major]}{tag_suffix}"
        )
    tools_version = versions["style_checker_tools_version"]
    images.append(f"ghcr.io/citusdata/stylechecker:{tools_version}{tag_suffix}")
    return images


def _default_inspect_image(image):
    result = subprocess.run(
        ["docker", "buildx", "imagetools", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or f"exit code {result.returncode}"
        raise RuntimeError(f"Required GHCR image not found: {image} ({detail})")


def verify_images_exist(images, inspect_image=None):
    """Verify every required GHCR image tag is published."""
    inspector = inspect_image or _default_inspect_image
    for image in images:
        inspector(image)


def ensure_not_regression(client, current_sha, new_sha, label):
    """Refuse updates where new_sha is behind or diverged from current_sha."""
    if current_sha == new_sha:
        return
    status = client.compare_commits(THE_PROCESS_REPO, current_sha, new_sha)
    if status not in ("ahead", "identical"):
        raise ValueError(
            f"Refusing to move {label} from {current_sha} to {new_sha}: "
            f"commit comparison status is {status!r}"
        )


def ensure_same_pg_majors(current_postgres, new_postgres, branch):
    """Refuse adding or removing PostgreSQL majors during automated sync."""
    current_majors = sorted(current_postgres, key=int)
    new_majors = sorted(new_postgres, key=int)
    if current_majors != new_majors:
        raise ValueError(
            f"PostgreSQL majors changed on {branch} "
            f"({current_majors} -> {new_majors}); a manual PR is required"
        )


def metadata_matches_branch(branch_config, versions):
    """Return True when only image_suffix and the_process_sha would change."""
    return (
        "upgrade_test_pg" in branch_config
        and branch_config["postgres"] == versions["postgres"]
        and branch_config["default_pg_major"] == versions["default_pg_major"]
        and sorted(branch_config["upgrade_test_pg"], key=int)
        == sorted(versions.get("upgrade_test_pg", []), key=int)
        and branch_config["style_checker_tools_version"]
        == versions["style_checker_tools_version"]
    )


def _branch_sort_key(branch_name):
    if branch_name == "main":
        return (0, 0, 0)
    parts = branch_name.removeprefix("release-").split(".")
    return (1, -int(parts[0]), -int(parts[1]))


def _fetch_json(client, repo, file_path, ref):
    raw = client.fetch_file(repo, file_path, ref)
    return json.loads(raw) if raw is not None else None


def list_citus_branches(client, citus_repo):
    """Return citus main and release-X.Y branches ordered main first, newest first."""
    return sorted(
        (
            branch
            for branch in client.list_branches(citus_repo)
            if CITUS_SYNC_BRANCH_RE.match(branch)
        ),
        key=_branch_sort_key,
    )


def discover_sync_targets(client, citus_repo, dispatch, inspect_image=None):
    """Plan which Citus branches to update and verify required release images."""
    if dispatch["event_type"] == EVENT_BRANCH_SYNC:
        open_prs = client.list_open_prs(citus_repo, SECURITY_SYNC_BRANCH)
        if not open_prs:
            print(f"No open PR found for {SECURITY_SYNC_BRANCH}; skipping branch sync.")
            return {"targets": [], "versions": None}
        branch_config = _fetch_json(
            client, citus_repo, CI_VERSIONS_PATH, SECURITY_SYNC_BRANCH
        )
        if branch_config is None:
            raise ValueError(f"{CI_VERSIONS_PATH} not found on {SECURITY_SYNC_BRANCH}")
        if branch_config["the_process_branch"] != dispatch["line"]:
            return {"targets": [], "versions": None}
        return {
            "targets": [
                {
                    "mode": "direct_dev_sync",
                    "base_branch": open_prs[0]["base"]["ref"],
                    "checkout_branch": SECURITY_SYNC_BRANCH,
                }
            ],
            "versions": None,
        }

    versions = _fetch_json(client, THE_PROCESS_REPO, "versions.json", dispatch["sha"])
    if versions is None:
        raise ValueError(
            f"versions.json not found in {THE_PROCESS_REPO} at {dispatch['sha']}"
        )
    if versions.get("line") != dispatch["line"]:
        raise ValueError(
            f"versions.json at {dispatch['sha']} belongs to line "
            f"{versions.get('line')!r}, not {dispatch['line']!r}"
        )
    verify_images_exist(
        required_ghcr_images(versions, dispatch["tag_suffix"]),
        inspect_image=inspect_image,
    )

    candidate_branches = list_citus_branches(client, citus_repo)
    security_prs = client.list_open_prs(citus_repo, SECURITY_SYNC_BRANCH)
    security_pr_bases = {pr["base"]["ref"] for pr in security_prs}
    security_config = (
        _fetch_json(client, citus_repo, CI_VERSIONS_PATH, SECURITY_SYNC_BRANCH)
        if security_pr_bases
        else None
    )

    targets = []
    for branch in candidate_branches:
        branch_config = _fetch_json(client, citus_repo, CI_VERSIONS_PATH, branch)
        if not branch_config or branch_config["the_process_branch"] != dispatch["line"]:
            continue

        route_to_security_pr = (
            branch in security_pr_bases
            and security_config is not None
            and security_config["the_process_branch"] == dispatch["line"]
            and metadata_matches_branch(branch_config, versions)
            and metadata_matches_branch(security_config, versions)
        )
        if route_to_security_pr:
            targets.append(
                {
                    "mode": "direct_security_sync",
                    "base_branch": branch,
                    "checkout_branch": SECURITY_SYNC_BRANCH,
                }
            )
            continue

        pr_branch = f"{PR_BRANCH_PREFIX}{branch}"
        has_open_pr = bool(
            client.list_open_prs(citus_repo, pr_branch, base_branch=branch)
        )
        targets.append(
            {
                "mode": "sync_pr",
                "base_branch": branch,
                "checkout_branch": pr_branch if has_open_pr else branch,
            }
        )

    return {"targets": targets, "versions": versions}


def update_devcontainer_dockerfile(content, postgres, default_pg_major):
    """Update pgenv build and switch PostgreSQL versions in .devcontainer/Dockerfile."""
    built_majors = set()

    def replace_build(match):
        prefix, major = match.group(1), match.group(2)
        built_majors.add(major)
        return f"{prefix}{postgres[major]}" if major in postgres else match.group(0)

    updated = PGENV_BUILD_RE.sub(replace_build, content)

    def replace_switch(match):
        prefix, switched_major = match.group(1), match.group(2)
        if default_pg_major in built_majors and default_pg_major in postgres:
            return f"{prefix}{postgres[default_pg_major]}"
        if switched_major in postgres:
            return f"{prefix}{postgres[switched_major]}"
        return match.group(0)

    return PGENV_SWITCH_RE.sub(replace_switch, updated)


def render_ci_versions_json(config):
    """Validate and serialize a .github/ci-versions.json document."""
    return json.dumps(ci_versions.parse_ci_versions(config), indent=2) + "\n"


def _run_git(repo_dir, args, check=True):
    result = subprocess.run(
        ["git", "-C", str(repo_dir), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if check and result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        raise RuntimeError(
            f"git {' '.join(args)} failed (exit {result.returncode}): {detail}"
        )
    return result


def _commit_files(repo_path, rel_paths, commit_message):
    _run_git(repo_path, ["add", *rel_paths])
    _run_git(
        repo_path,
        [
            "-c",
            f"user.name={BOT_GIT_NAME}",
            "-c",
            f"user.email={BOT_GIT_EMAIL}",
            "commit",
            "-m",
            commit_message,
        ],
    )


def _remote_branch_sha(repo_path, branch):
    result = _run_git(
        repo_path, ["ls-remote", "--heads", "origin", f"refs/heads/{branch}"]
    )
    line = result.stdout.strip().splitlines()
    return line[0].split()[0] if line else None


def _plan_sync_file_updates(repo_path, dispatch, versions):
    updated_config = {
        "the_process_branch": dispatch["line"],
        "the_process_sha": dispatch["sha"],
        "image_suffix": dispatch["tag_suffix"],
        "postgres": versions["postgres"],
        "default_pg_major": versions["default_pg_major"],
        "upgrade_test_pg": versions.get("upgrade_test_pg", []),
        "style_checker_tools_version": versions["style_checker_tools_version"],
    }
    new_versions_text = render_ci_versions_json(updated_config)

    planned = {}
    versions_file = repo_path / CI_VERSIONS_PATH
    current_versions = (
        versions_file.read_text(encoding="utf-8") if versions_file.is_file() else None
    )
    if current_versions != new_versions_text:
        planned[CI_VERSIONS_PATH] = new_versions_text

    dockerfile_path = repo_path / DEVCONTAINER_DOCKERFILE_PATH
    if dockerfile_path.is_file():
        old_dockerfile = dockerfile_path.read_text(encoding="utf-8")
        new_dockerfile = update_devcontainer_dockerfile(
            old_dockerfile, versions["postgres"], versions["default_pg_major"]
        )
        if new_dockerfile != old_dockerfile:
            planned[DEVCONTAINER_DOCKERFILE_PATH] = new_dockerfile

    return planned


def _apply_sync_pr(
    client, citus_repo, repo_path, dispatch, base_branch, checkout_branch, versions
):
    pr_branch = f"{PR_BRANCH_PREFIX}{base_branch}"
    if checkout_branch == pr_branch:
        open_prs = client.list_open_prs(citus_repo, pr_branch, base_branch=base_branch)
        if not open_prs:
            raise RuntimeError(
                f"Open PR for {pr_branch} targeting {base_branch} closed during sync; "
                "rerun workflow to open a new sync PR."
            )
        open_pr = open_prs[0]
        stale_sha = None
    elif checkout_branch == base_branch:
        # Record any stale branch tip first so concurrent pushes fail the lease.
        stale_sha = _remote_branch_sha(repo_path, pr_branch)
        if client.list_open_prs(citus_repo, pr_branch):
            raise RuntimeError(
                f"An open PR already exists for {pr_branch}; "
                "rerun workflow to update it without rebuilding the branch."
            )
        open_pr = None
    else:
        raise ValueError(
            f"Unexpected checkout_branch {checkout_branch!r} for base {base_branch!r}"
        )

    checked_configs = [
        (checkout_branch, ci_versions.load_ci_versions(repo_path / CI_VERSIONS_PATH))
    ]
    if open_pr is not None:
        base_config = _fetch_json(client, citus_repo, CI_VERSIONS_PATH, base_branch)
        if base_config is None:
            raise ValueError(f"{CI_VERSIONS_PATH} missing on {base_branch}")
        checked_configs.insert(0, (base_branch, base_config))

    for label, config in checked_configs:
        ensure_not_regression(client, config["the_process_sha"], dispatch["sha"], label)
        ensure_same_pg_majors(config["postgres"], versions["postgres"], label)

    planned = _plan_sync_file_updates(repo_path, dispatch, versions)
    if not planned:
        return {"changed": "false", "mode": "sync_pr", "branch": pr_branch}

    short_sha = dispatch["short_sha"]
    for rel_path, new_text in planned.items():
        (repo_path / rel_path).write_text(new_text, encoding="utf-8", newline="\n")
    _commit_files(
        repo_path, list(planned), f"Sync CI versions to the-process@{short_sha}"
    )

    push_args = ["push"]
    if open_pr is None and stale_sha:
        push_args.append(f"--force-with-lease=refs/heads/{pr_branch}:{stale_sha}")
    push_args.extend(["origin", f"HEAD:refs/heads/{pr_branch}"])
    _run_git(repo_path, push_args)

    pr_title = f"Sync CI versions to the-process@{short_sha} ({base_branch})"
    pr_body = (
        f"Automated CI version sync from `{THE_PROCESS_REPO}` "
        f"(`{dispatch['line']}` @ `{dispatch['sha']}`, "
        f"suffix `{dispatch['tag_suffix']}`)."
    )
    if open_pr is None:
        client.create_pull_request(
            citus_repo,
            head=pr_branch,
            base=base_branch,
            title=pr_title,
            body=pr_body,
        )
    else:
        client.update_pull_request(
            citus_repo,
            pr_number=open_pr["number"],
            title=pr_title,
            body=pr_body,
        )
    return {"changed": "true", "mode": "sync_pr", "branch": pr_branch}


def _apply_direct_security_sync(
    client,
    citus_repo,
    repo_path,
    dispatch,
    mode,
    base_branch,
    checkout_branch,
    versions,
):
    if checkout_branch != SECURITY_SYNC_BRANCH:
        raise ValueError(
            f"Direct push is only allowed on {SECURITY_SYNC_BRANCH!r}, "
            f"got {checkout_branch!r}"
        )
    has_open_pr = bool(
        client.list_open_prs(citus_repo, SECURITY_SYNC_BRANCH, base_branch=base_branch)
    )
    if not has_open_pr:
        if mode == "direct_dev_sync":
            print(f"No open PR for {SECURITY_SYNC_BRANCH}; skipping direct push.")
            return {"changed": "false", "mode": mode, "branch": SECURITY_SYNC_BRANCH}
        raise RuntimeError(
            f"Open PR for {SECURITY_SYNC_BRANCH} targeting {base_branch} "
            "closed during sync; rerun workflow to open a normal sync PR."
        )

    versions_file = repo_path / CI_VERSIONS_PATH
    current_config = ci_versions.load_ci_versions(versions_file)
    updated_config = dict(current_config)

    if mode == "direct_dev_sync":
        if current_config["the_process_sha"] == dispatch["sha"]:
            return {"changed": "false", "mode": mode, "branch": SECURITY_SYNC_BRANCH}
        status = client.compare_commits(
            THE_PROCESS_REPO, current_config["the_process_sha"], dispatch["sha"]
        )
        if status != "ahead":
            print(
                f"Skipping {SECURITY_SYNC_BRANCH}: the-process@{dispatch['short_sha']} "
                f"is {status} relative to {current_config['the_process_sha'][:7]}."
            )
            return {"changed": "false", "mode": mode, "branch": SECURITY_SYNC_BRANCH}
        updated_config["image_suffix"] = dispatch["tag_suffix"]
        commit_message = (
            f"Update CI image suffix to {dispatch['tag_suffix']} for "
            f"the-process@{dispatch['short_sha']}"
        )
    else:
        base_config = _fetch_json(client, citus_repo, CI_VERSIONS_PATH, base_branch)
        if base_config is None:
            raise ValueError(f"{CI_VERSIONS_PATH} missing on {base_branch}")
        ensure_not_regression(
            client, base_config["the_process_sha"], dispatch["sha"], base_branch
        )
        ensure_not_regression(
            client,
            current_config["the_process_sha"],
            dispatch["sha"],
            SECURITY_SYNC_BRANCH,
        )
        ensure_same_pg_majors(
            base_config["postgres"], versions["postgres"], base_branch
        )
        if not (
            metadata_matches_branch(base_config, versions)
            and metadata_matches_branch(current_config, versions)
        ):
            raise ValueError(
                f"{SECURITY_SYNC_BRANCH} metadata diverged from {dispatch['line']}"
            )
        updated_config["the_process_sha"] = dispatch["sha"]
        updated_config["image_suffix"] = dispatch["tag_suffix"]
        commit_message = f"Sync CI image suffix to the-process@{dispatch['short_sha']}"

    new_text = render_ci_versions_json(updated_config)
    if versions_file.read_text(encoding="utf-8") == new_text:
        return {"changed": "false", "mode": mode, "branch": SECURITY_SYNC_BRANCH}

    versions_file.write_text(new_text, encoding="utf-8", newline="\n")
    _commit_files(repo_path, [CI_VERSIONS_PATH], commit_message)
    _run_git(repo_path, ["push", "origin", f"HEAD:refs/heads/{SECURITY_SYNC_BRANCH}"])
    return {"changed": "true", "mode": mode, "branch": SECURITY_SYNC_BRANCH}


def apply_sync_target(client, citus_repo, repo_dir, dispatch, target, versions=None):
    """Apply a discovered sync target inside a checked-out target repository."""
    repo_path = Path(repo_dir)
    mode = target["mode"]
    base_branch = target["base_branch"]
    checkout_branch = target["checkout_branch"]

    if mode in ("direct_dev_sync", "direct_security_sync"):
        return _apply_direct_security_sync(
            client,
            citus_repo,
            repo_path,
            dispatch,
            mode,
            base_branch,
            checkout_branch,
            versions,
        )
    if mode == "sync_pr":
        return _apply_sync_pr(
            client,
            citus_repo,
            repo_path,
            dispatch,
            base_branch,
            checkout_branch,
            versions,
        )
    raise ValueError(f"Unknown sync mode: {mode!r}")


def _emit_outputs(outputs, github_output):
    if github_output:
        ci_versions.write_github_output(outputs, github_output)
    else:
        print(json.dumps(outputs, indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Sync Citus CI versions.")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("discover")
    apply_parser = subparsers.add_parser("apply")
    apply_parser.add_argument("--repo-dir", required=True)
    args = parser.parse_args(argv)

    citus_repo = os.environ["GITHUB_REPOSITORY"]
    github_output = os.environ.get("GITHUB_OUTPUT")
    dispatch = validate_dispatch_inputs(
        os.environ.get("EVENT_TYPE", ""),
        os.environ.get("LINE", ""),
        os.environ.get("SHA", ""),
        os.environ.get("TAG_SUFFIX", ""),
        target_branch=os.environ.get("TARGET_BRANCH", ""),
    )
    client = github_api.GitHubClient()

    if args.command == "discover":
        plan = discover_sync_targets(client, citus_repo, dispatch)
        outputs = {
            "targets": json.dumps(plan["targets"], separators=(",", ":")),
            "versions_json": (
                json.dumps(plan["versions"], separators=(",", ":"))
                if plan["versions"] is not None
                else ""
            ),
        }
        _emit_outputs(outputs, github_output)
        return 0

    raw_versions = os.environ.get("VERSIONS_JSON", "")
    versions = json.loads(raw_versions) if raw_versions else None
    target = {
        "mode": os.environ["SYNC_MODE"],
        "base_branch": os.environ["BASE_BRANCH"],
        "checkout_branch": os.environ["CHECKOUT_BRANCH"],
    }
    outputs = apply_sync_target(
        client, citus_repo, args.repo_dir, dispatch, target, versions=versions
    )
    _emit_outputs(outputs, github_output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
