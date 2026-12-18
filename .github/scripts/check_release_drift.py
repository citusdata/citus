#!/usr/bin/env python3
"""Check Citus release versions across repos and registries, and report drift."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import ci_versions  # noqa: E402
import github_api  # noqa: E402
import sync_ci_versions  # noqa: E402

CITUS_REPO = "citusdata/citus"
THE_PROCESS_REPO = sync_ci_versions.THE_PROCESS_REPO

ISSUE_TITLE = "Weekly release drift report"
CLOSE_COMMENT = "All release checks match. Closing this report."
DRIFT_GUIDE_PATH = ".github/skills/citus-release-process/references/drift-report.md"
DRIFT_GUIDE_URL = f"https://github.com/citusdata/citus/blob/main/{DRIFT_GUIDE_PATH}"

CATEGORY_ORDER = (
    "CI versions",
    "Devcontainer",
)

RELEASE_SUFFIX_RE = re.compile(r"^-v([0-9a-f]{7,40})$")

# Copied from citusdata/the-process .github/workflows/build-test-images.yml
# push paths filter (owner).
THE_PROCESS_IMAGE_PATHS = (
    "versions.json",
    ".github/scripts/versions.py",
    ".github/scripts/notify_citus.py",
    ".github/workflows/build-test-images.yml",
    ".github/workflows/reusable-build-test-images.yml",
)
THE_PROCESS_IMAGE_PREFIX = "circleci/images/"


class _SourceError(RuntimeError):
    """Raised when a required source file or endpoint cannot be read or parsed."""

    def __init__(self, what, where, reason):
        super().__init__(what, where, reason)
        self.what = what
        self.where = where
        self.reason = reason


@dataclass(frozen=True)
class DriftItem:
    """One drift finding or unreadable source in the weekly report."""

    category: str
    what: str
    where: str
    expected: str
    found: str
    how_to_fix: str
    could_not_check: bool = False


@dataclass(frozen=True)
class _TheProcessLine:
    head_sha: str | None = None
    versions: dict | None = None
    missing_file: bool = False
    error: str | None = None


def _fix(step):
    return f"{step} (see [drift-report.md]({DRIFT_GUIDE_URL}))."


def _drift(category, what, where, expected, found, fix_step):
    return DriftItem(category, what, where, expected, found, _fix(fix_step))


def _cannot_check(category, what, where, reason):
    return DriftItem(
        category,
        what,
        where,
        "Readable source",
        f"could not check ({reason})",
        _fix("Verify the source is reachable and retry the workflow"),
        could_not_check=True,
    )


def _capture_source(category, fn, *args):
    try:
        return fn(*args)
    except _SourceError as exc:
        return [_cannot_check(category, exc.what, exc.where, exc.reason)]


def _read_source(category, fn, *args):
    try:
        return fn(*args), []
    except _SourceError as exc:
        return None, [_cannot_check(category, exc.what, exc.where, exc.reason)]


def _call_source(what, where, fn, *args, errors=(github_api.GitHubApiError,)):
    try:
        return fn(*args)
    except errors as exc:
        raise _SourceError(what, where, str(exc)) from exc


def _touches_the_process_images(filenames):
    return any(
        name in THE_PROCESS_IMAGE_PATHS or name.startswith(THE_PROCESS_IMAGE_PREFIX)
        for name in filenames
    )


def _format_postgres_map(postgres):
    ordered = sorted(postgres.items(), key=lambda item: int(item[0]))
    return ", ".join(f"{major}: {ver}" for major, ver in ordered)


def _load_the_process_line(client, branch, cache):
    """Fetch and cache the-process head SHA and versions.json."""
    if branch in cache:
        return cache[branch]

    entry = _fetch_the_process_line(client, branch)
    cache[branch] = entry
    return entry


def _fetch_the_process_line(client, branch):
    try:
        head_sha = client.get_branch_head_sha(THE_PROCESS_REPO, branch)
        if head_sha is None:
            return _TheProcessLine(error=f"branch {branch} not found")
        raw = client.fetch_file(THE_PROCESS_REPO, "versions.json", head_sha)
    except github_api.GitHubApiError as exc:
        return _TheProcessLine(error=str(exc))

    if raw is None:
        return _TheProcessLine(head_sha=head_sha, missing_file=True)

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        return _TheProcessLine(head_sha=head_sha, error=f"invalid versions.json: {exc}")
    if not isinstance(data, dict):
        return _TheProcessLine(
            head_sha=head_sha, error="versions.json is not a JSON object"
        )
    return _TheProcessLine(head_sha=head_sha, versions=data)


def _load_branch_config(client, citus_repo, branch):
    where = f"{citus_repo}@{branch}:{sync_ci_versions.CI_VERSIONS_PATH}"
    raw = _call_source(
        f"CI versions on {branch}",
        where,
        client.fetch_file,
        citus_repo,
        sync_ci_versions.CI_VERSIONS_PATH,
        branch,
    )
    if raw is None:
        if branch == "main":
            raise _SourceError("CI versions on main", where, "file not found")
        return None
    parsed = _call_source(
        f"CI versions on {branch}",
        where,
        json.loads,
        raw,
        errors=(json.JSONDecodeError,),
    )
    return _call_source(
        f"CI versions on {branch}",
        where,
        ci_versions.parse_ci_versions,
        parsed,
        errors=(ValueError,),
    )


def discover_citus_branch_configs(client, citus_repo):
    """Discover citus branches carrying .github/ci-versions.json and read errors."""
    candidates, items = _read_source(
        "CI versions",
        _call_source,
        "Citus branch list",
        citus_repo,
        sync_ci_versions.list_citus_branches,
        client,
        citus_repo,
    )
    if items:
        return [], items

    branch_configs = []
    for branch in candidates:
        config, branch_items = _read_source(
            "CI versions", _load_branch_config, client, citus_repo, branch
        )
        items.extend(branch_items)
        if config is not None:
            branch_configs.append((branch, config))
    return branch_configs, items


def _check_image_suffix(branch, config, where, sync_fix):
    suffix = config["image_suffix"]
    if suffix.startswith("-dev-"):
        return _drift(
            "CI versions",
            f"Development image suffix on {branch}",
            where,
            "Release image suffix (-v<7-char sha>)",
            suffix,
            sync_fix,
        )
    match = RELEASE_SUFFIX_RE.match(suffix)
    if not match or not config["the_process_sha"].startswith(match.group(1)):
        return _drift(
            "CI versions",
            f"Image suffix mismatch on {branch}",
            where,
            f"-v{config['the_process_sha'][:7]}",
            suffix,
            sync_fix,
        )
    return None


def _check_the_process_sha(
    client, branch, config, tp_sha, field_mismatch, where, sync_fix
):
    branch_sha = config["the_process_sha"]
    if branch_sha == tp_sha:
        return []

    tp_branch = config["the_process_branch"]
    details = _call_source(
        f"the-process commit comparison for {branch}",
        f"{THE_PROCESS_REPO}@{tp_branch}",
        client.compare_commits_details,
        THE_PROCESS_REPO,
        branch_sha,
        tp_sha,
    )
    status = details["status"]
    files = details["files"]
    # Docs-only commits on the-process do not rebuild images.
    # GitHub caps /compare file lists at 300 entries, so treat >=300 as image-touching.
    behind_on_images = status == "ahead" and (
        field_mismatch
        or files is None
        or len(files) >= 300
        or _touches_the_process_images(files)
    )
    if status in ("behind", "diverged") or behind_on_images:
        status_note = {
            "behind": " (ahead of the-process tip)",
            "diverged": " (diverged from the-process tip)",
        }.get(status, "")
        return [
            _drift(
                "CI versions",
                f"the-process commit SHA on {branch}",
                where,
                tp_sha[:12],
                f"{branch_sha[:12]}{status_note}",
                sync_fix,
            )
        ]
    return []


def check_ci_versions(client, citus_repo, branch_configs, the_process_cache):
    """Compare each citus branch's ci-versions.json against its the-process line."""
    items = []
    for branch, config in branch_configs:
        where = f"{citus_repo}@{branch}:{sync_ci_versions.CI_VERSIONS_PATH}"
        tp_branch = config["the_process_branch"]
        sync_fix = (
            f"Merge the CI sync PR for {branch} or re-run build-test-images.yml "
            f"on {THE_PROCESS_REPO}@{tp_branch}"
        )

        suffix_item = _check_image_suffix(branch, config, where, sync_fix)
        if suffix_item:
            items.append(suffix_item)

        line = _load_the_process_line(client, tp_branch, the_process_cache)
        if line.versions is None:
            reason = "versions.json not found" if line.missing_file else line.error
            items.append(
                _cannot_check(
                    "CI versions",
                    f"the-process versions for {branch}",
                    f"{THE_PROCESS_REPO}@{tp_branch}:versions.json",
                    reason,
                )
            )
            continue

        tp = line.versions
        tp_upgrade_pg = sorted(tp.get("upgrade_test_pg", []), key=int)
        comparisons = (
            (
                f"PostgreSQL versions on {branch}",
                _format_postgres_map(tp["postgres"]),
                _format_postgres_map(config["postgres"]),
            ),
            (
                f"Default PostgreSQL major on {branch}",
                tp["default_pg_major"],
                config["default_pg_major"],
            ),
            (
                f"Style checker version on {branch}",
                tp["style_checker_tools_version"],
                config["style_checker_tools_version"],
            ),
            (
                f"Upgrade test PostgreSQL majors on {branch}",
                ", ".join(tp_upgrade_pg) or "(none)",
                ", ".join(config["upgrade_test_pg"]) or "(none)",
            ),
        )
        field_mismatch = False
        for what, expected, found in comparisons:
            if expected != found:
                field_mismatch = True
                items.append(
                    _drift("CI versions", what, where, expected, found, sync_fix)
                )

        items.extend(
            _capture_source(
                "CI versions",
                _check_the_process_sha,
                client,
                branch,
                config,
                line.head_sha,
                field_mismatch,
                where,
                sync_fix,
            )
        )

    return items


def _extract_pgenv_lines(dockerfile_text, exclude_majors=()):
    lines = []
    for line in dockerfile_text.splitlines():
        match = sync_ci_versions.PGENV_BUILD_RE.search(
            line
        ) or sync_ci_versions.PGENV_SWITCH_RE.search(line)
        if match and match.group(2) not in exclude_majors:
            lines.append(line.strip())
    return lines


def _check_devcontainer_branch(client, citus_repo, branch, config):
    where = f"{citus_repo}@{branch}:{sync_ci_versions.DEVCONTAINER_DOCKERFILE_PATH}"
    current_text = _call_source(
        f"Devcontainer on {branch}",
        where,
        client.fetch_file,
        citus_repo,
        sync_ci_versions.DEVCONTAINER_DOCKERFILE_PATH,
        branch,
    )
    if current_text is None:
        return []

    expected_text = sync_ci_versions.update_devcontainer_dockerfile(
        current_text, config["postgres"], config["default_pg_major"]
    )
    built_majors = {
        m.group(2) for m in sync_ci_versions.PGENV_BUILD_RE.finditer(current_text)
    }
    switch_majors = {
        m.group(2) for m in sync_ci_versions.PGENV_SWITCH_RE.finditer(current_text)
    }
    unknown_majors = sorted(
        (built_majors | switch_majors) - set(config["postgres"]), key=int
    )
    unbuilt_switch = sorted(switch_majors - built_majors, key=int)

    if not (expected_text != current_text or unknown_majors or unbuilt_switch):
        return []

    found_lines = _extract_pgenv_lines(current_text)
    expected_lines = _extract_pgenv_lines(
        expected_text, exclude_majors=set(unknown_majors)
    )
    notes = []
    if unknown_majors:
        notes.append(f"unsupported PG majors: {', '.join(unknown_majors)}")
    if unbuilt_switch:
        notes.append(f"pgenv switch not built: {', '.join(unbuilt_switch)}")
    extra = f"; {'; '.join(notes)}" if notes else ""
    return [
        _drift(
            "Devcontainer",
            f"Devcontainer PostgreSQL versions on {branch}",
            where,
            "; ".join(expected_lines) or _format_postgres_map(config["postgres"]),
            ("; ".join(found_lines) or "(no pgenv lines)") + extra,
            f"Update .devcontainer/Dockerfile on {branch} to match "
            ".github/ci-versions.json, or merge the open CI sync PR",
        )
    ]


def check_devcontainers(client, citus_repo, branch_configs):
    """Verify .devcontainer/Dockerfile PostgreSQL versions match ci-versions.json."""
    items = []
    for branch, config in branch_configs:
        items.extend(
            _capture_source(
                "Devcontainer",
                _check_devcontainer_branch,
                client,
                citus_repo,
                branch,
                config,
            )
        )
    return items


def run_all_checks(client, citus_repo=CITUS_REPO):
    """Run all weekly release drift checks and return the list of DriftItem findings."""
    branch_configs, items = discover_citus_branch_configs(client, citus_repo)
    the_process_cache = {}
    items.extend(
        check_ci_versions(client, citus_repo, branch_configs, the_process_cache)
    )
    items.extend(check_devcontainers(client, citus_repo, branch_configs))
    return items


def render_report(items):
    """Render drift findings as a Markdown issue body."""
    drift_count = sum(1 for item in items if not item.could_not_check)
    unreadable_count = sum(1 for item in items if item.could_not_check)

    lines = [
        "Automated weekly check of Citus release versions across `citus` and "
        "`the-process`.",
        "",
        f"Guide: [{DRIFT_GUIDE_PATH}]({DRIFT_GUIDE_URL})",
        "",
        f"Found **{len(items)}** item(s) needing attention "
        f"({drift_count} drift, {unreadable_count} could not check).",
    ]

    by_category = {}
    for item in items:
        by_category.setdefault(item.category, []).append(item)

    ordered_categories = list(CATEGORY_ORDER) + [
        cat for cat in by_category if cat not in CATEGORY_ORDER
    ]
    for category in ordered_categories:
        cat_items = by_category.get(category)
        if not cat_items:
            continue
        lines.append("")
        lines.append(f"### {category}")
        lines.append("")
        for item in cat_items:
            lines.append(f"- **{item.what}**")
            lines.append(f"  - **Where:** `{item.where}`")
            lines.append(f"  - **Expected:** {item.expected}")
            lines.append(f"  - **Found:** {item.found}")
            lines.append(f"  - **How to fix:** {item.how_to_fix}")

    return "\n".join(lines) + "\n"


def sync_drift_issue(client, citus_repo, items, dry_run=False, creator=None):
    """Open, update, or close the weekly drift issue based on check findings."""
    if dry_run:
        if not items:
            print("All release checks match. No drift issue would be open.")
            return {"action": "dry_run_clear"}
        body = render_report(items)
        print(f"# {ISSUE_TITLE}\n\n{body}", end="")
        return {"action": "dry_run_report", "body": body}

    open_issues = client.list_open_issues(
        citus_repo, title=ISSUE_TITLE, creator=creator
    )

    if not items:
        if open_issues:
            issue_number = open_issues[0]["number"]
            client.close_issue(citus_repo, issue_number, comment=CLOSE_COMMENT)
            print(f"All release checks match. Closed issue #{issue_number}.")
            return {"action": "closed", "issue_number": issue_number}
        print("All release checks match. No open drift issue.")
        return {"action": "clear"}

    body = render_report(items)
    if open_issues:
        issue_number = open_issues[0]["number"]
        client.update_issue_body(citus_repo, issue_number, body)
        print(f"Updated drift issue #{issue_number} with {len(items)} item(s).")
        return {"action": "updated", "issue_number": issue_number}

    created = client.create_issue(citus_repo, ISSUE_TITLE, body)
    print(f"Opened drift issue #{created['number']} with {len(items)} item(s).")
    return {"action": "opened", "issue_number": created["number"]}


def _env_flag(name):
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run the weekly Citus release drift check."
    )
    parser.add_argument(
        "--repo",
        default=os.environ.get("CITUS_REPO") or CITUS_REPO,
        help="GitHub repository for Citus and the drift issue",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=_env_flag("DRY_RUN"),
        help="Print the report without creating, updating, or closing any issue",
    )
    args = parser.parse_args(argv)

    creator = (
        "github-actions[bot]" if os.environ.get("GITHUB_ACTIONS") == "true" else None
    )
    client = github_api.GitHubClient()
    items = run_all_checks(client, citus_repo=args.repo)
    sync_drift_issue(client, args.repo, items, dry_run=args.dry_run, creator=creator)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
