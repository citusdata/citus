#!/usr/bin/env python3
"""Check Citus release versions across repos and registries, and report drift."""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import ci_versions  # noqa: E402
import github_api  # noqa: E402
import release_parsers  # noqa: E402
import sync_ci_versions  # noqa: E402

CITUS_REPO = "citusdata/citus"
THE_PROCESS_REPO = sync_ci_versions.THE_PROCESS_REPO
PACKAGING_REPO = "citusdata/packaging"
DOCKER_REPO = "citusdata/docker"
TOOLS_REPO = "citusdata/tools"

ISSUE_TITLE = "Weekly release drift report"
CLOSE_COMMENT = "All release checks match. Closing this report."
DRIFT_GUIDE_PATH = ".github/skills/citus-release-process/references/drift-report.md"
DRIFT_GUIDE_URL = f"https://github.com/citusdata/citus/blob/main/{DRIFT_GUIDE_PATH}"

# Copied from citusdata/tools packaging_automation/docker_release_policy.py (owner).
APT_PACKAGES_INDEX_URL = (
    "https://packagecloud.io/citusdata/community/debian/dists/trixie/"
    "main/binary-amd64/Packages"
)
PGXN_CITUS_URL = "https://api.pgxn.org/dist/citus.json"
DOCKER_HUB_TAG_URL = "https://hub.docker.com/v2/repositories/citusdata/citus/tags/{tag}"
SETUP_TOOLS_ACTION_PATH = ".github/actions/setup-tools/action.yml"

CATEGORY_ORDER = (
    "General",
    "CI versions",
    "Devcontainer",
    "Packages",
    "PGXN",
    "Docker",
    "Tools",
    "the-process upgrade_from",
)

DOCKERFILE_FROM_PG_RE = re.compile(
    r"^FROM[ \t]+postgres:(?P<major>[0-9]+)(?:\.[0-9]+|(?:alpha|beta|rc)[0-9]+)",
    re.MULTILINE,
)
README_PG_VERSION_RE = re.compile(
    r"PostgreSQL ([0-9]+(?:\.[0-9]+|(?:alpha|beta|rc)[0-9]+))(?![0-9]|\.[0-9])"
)
SETUP_TOOLS_PIN_RE = re.compile(
    r"^[ \t]*(?:-[ \t]+)?uses:[ \t]*['\"]?"
    r"citusdata/tools/\.github/actions/setup-tools@([^'\"\s#]+)['\"]?",
    re.MULTILINE,
)
TOOLS_RELEASE_TAG_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
THE_PROCESS_LINE_BRANCH_RE = re.compile(r"^(?:master|release-(\d+)(?:\.(\d+))?)$")
CITUS_RELEASE_BRANCH_RE = re.compile(r"^release-(\d+)\.(\d+)$")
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


class HttpFetchError(RuntimeError):
    """Raised when a public HTTP endpoint cannot be read."""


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


def default_http_get(url, timeout=30):
    """Fetch a public HTTP URL and return (status_code, body_text) for 200 or 404."""
    request = urllib.request.Request(
        url, headers={"User-Agent": "citus-weekly-release-drift"}
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return 404, ""
        raise HttpFetchError(f"HTTP {exc.code} from {url}") from exc
    except (urllib.error.URLError, http.client.HTTPException, OSError) as exc:
        raise HttpFetchError(f"request to {url} failed: {exc}") from exc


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


def _call_source(
    what, where, fn, *args, errors=(github_api.GitHubApiError, HttpFetchError)
):
    try:
        return fn(*args)
    except errors as exc:
        raise _SourceError(what, where, str(exc)) from exc


def _require_repo_file(client, repo, path, ref, what):
    where = f"{repo}@{ref}:{path}"
    content = _call_source(what, where, client.fetch_file, repo, path, ref)
    if content is None:
        raise _SourceError(what, where, "file not found")
    return content


def _require_http_200(http_get, url, what):
    status, body = _call_source(what, url, http_get, url)
    if status != 200:
        raise _SourceError(what, url, f"HTTP {status}")
    return body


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


def _load_citus_tags(client, citus_repo):
    raw_tags = _call_source(
        "Citus release tags", citus_repo, client.list_tags, citus_repo
    )
    stable_tags = []
    stable_by_major = {}
    for raw_tag in raw_tags:
        parsed = release_parsers.parse_citus_tag(raw_tag)
        if parsed is None or parsed.is_prerelease:
            continue
        stable_tags.append(parsed)
        current = stable_by_major.get(parsed.major)
        if current is None or parsed.release_tuple > current.release_tuple:
            stable_by_major[parsed.major] = parsed
    if not stable_by_major:
        raise _SourceError(
            "Citus release tags", citus_repo, "no stable vX.Y.Z tags found"
        )
    newest_stable = max(stable_by_major.values(), key=lambda tag: tag.release_tuple)
    return stable_tags, stable_by_major, newest_stable


def _supported_citus_majors(branch_configs):
    """Return {major: sorted_pg_majors} for citus release branches with CI files."""
    best_by_major = {}
    for branch, config in branch_configs:
        match = CITUS_RELEASE_BRANCH_RE.match(branch)
        if not match:
            continue
        major, minor = int(match.group(1)), int(match.group(2))
        pg_majors = sorted(config["postgres"], key=int)
        if major not in best_by_major or minor > best_by_major[major][0]:
            best_by_major[major] = (minor, pg_majors)
    return {major: pg_majors for major, (_, pg_majors) in best_by_major.items()}


def _fetch_apt_packages(http_get):
    body = _require_http_200(
        http_get, APT_PACKAGES_INDEX_URL, "Packagecloud Debian APT index"
    )
    packages = release_parsers.parse_apt_packages_index(body)
    if not packages:
        raise _SourceError(
            "Packagecloud Debian APT index",
            APT_PACKAGES_INDEX_URL,
            "empty package index",
        )
    return packages


# Package name and version format follow citusdata/packaging and citusdata/tools
# (owners).
def _package_revisions(apt_packages, pg_major, release_line, version):
    pkg_name = f"postgresql-{pg_major}-citus-{release_line}"
    rev_re = re.compile(rf"^{re.escape(version)}\.citus-([1-9]\d*)$")
    return [
        int(match.group(1))
        for ver in apt_packages.get(pkg_name, ())
        if (match := rev_re.match(ver))
    ]


def check_packages(branch_configs, stable_by_major, apt_packages):
    """Verify newest stable release of each supported Citus major is on packagecloud."""
    supported = _supported_citus_majors(branch_configs)
    if not supported or not stable_by_major or apt_packages is None:
        return []

    items = []
    for major in sorted(supported, reverse=True):
        release = stable_by_major.get(major)
        if release is None:
            continue

        missing = [
            f"postgresql-{pg}-citus-{release.line}"
            for pg in supported[major]
            if not _package_revisions(
                apt_packages, pg, release.line, release.base_version
            )
        ]
        if missing:
            items.append(
                _drift(
                    "Packages",
                    f"Packagecloud packages for Citus {release.base_version}",
                    APT_PACKAGES_INDEX_URL,
                    f"{', '.join(missing)} at {release.base_version}.citus-*",
                    "missing from Debian trixie APT index",
                    f"Run citus-release.yml on {PACKAGING_REPO}@develop for "
                    f"{release.tag} and check packagecloud uploads",
                )
            )

    return items


def _check_pgxn_version(newest_stable, http_get):
    body = _require_http_200(http_get, PGXN_CITUS_URL, "PGXN Citus version")
    data = _call_source(
        "PGXN Citus version",
        PGXN_CITUS_URL,
        json.loads,
        body,
        errors=(json.JSONDecodeError,),
    )
    pgxn_version = data.get("version") if isinstance(data, dict) else None
    if not isinstance(pgxn_version, str) or not pgxn_version:
        raise _SourceError(
            "PGXN Citus version", PGXN_CITUS_URL, "missing version field"
        )
    if pgxn_version == newest_stable.base_version:
        return []
    return [
        _drift(
            "PGXN",
            "PGXN Citus version",
            PGXN_CITUS_URL,
            newest_stable.base_version,
            pgxn_version,
            f"Run citus-release.yml on {PACKAGING_REPO}@develop for "
            f"{newest_stable.tag} and merge the pgxn-citus PR",
        )
    ]


def check_pgxn(newest_stable, http_get):
    """Verify PGXN's current Citus version matches the newest stable release."""
    if newest_stable is None:
        return []
    return _capture_source("PGXN", _check_pgxn_version, newest_stable, http_get)


# Copied from citusdata/tools packaging_automation/docker_release_policy.py
# decide_docker_release (owner). If only tools changes this policy, this check
# under-reports and never false-alarms.
def _check_docker_version_rule(docker_tag, stable_tags, newest_stable):
    where = f"{DOCKER_REPO}@master:Dockerfile"
    if newest_stable.major > docker_tag.major:
        return [
            _drift(
                "Docker",
                "Docker Citus major line",
                where,
                f"Citus {newest_stable.major}.x ({newest_stable.base_version}); "
                "needs a manual Docker PR",
                docker_tag.version,
                f"Open a manual PR in {DOCKER_REPO} using "
                f"update_docker --prj_ver {newest_stable.base_version} --exec_path DIR",
            )
        ]

    same_major_minors = [
        tag for tag in stable_tags if tag.major == docker_tag.major and tag.patch == 0
    ]
    if not same_major_minors:
        return []

    newest_minor = max(same_major_minors, key=lambda tag: tag.release_tuple)
    if docker_tag.sort_key < newest_minor.sort_key:
        return [
            _drift(
                "Docker",
                "Docker Citus minor version",
                where,
                newest_minor.base_version,
                docker_tag.version,
                f"Run citus-release.yml on {PACKAGING_REPO}@develop for "
                f"{newest_minor.tag} or update {DOCKER_REPO}",
            )
        ]
    return []


def _load_docker_release(client):
    dockerfile_text = _require_repo_file(
        client, DOCKER_REPO, "Dockerfile", "master", "Docker Dockerfile"
    )
    docker_version, docker_revision = _call_source(
        "Docker Dockerfile",
        f"{DOCKER_REPO}@master:Dockerfile",
        release_parsers.parse_dockerfile_release,
        dockerfile_text,
        errors=(ValueError,),
    )
    return dockerfile_text, docker_version, docker_revision


def _check_docker_hub_tag(http_get, docker_version):
    hub_url = DOCKER_HUB_TAG_URL.format(tag=docker_version)
    status, _ = _call_source("Docker Hub image tag", hub_url, http_get, hub_url)
    if status == 404:
        return [
            _drift(
                "Docker",
                "Docker Hub image tag",
                hub_url,
                f"citusdata/citus:{docker_version}",
                "tag not found on Docker Hub (HTTP 404)",
                f"Run publish_docker_images_on_manual.yml on {DOCKER_REPO} "
                f"for tag v{docker_version}",
            )
        ]
    if status != 200:
        raise _SourceError("Docker Hub image tag", hub_url, f"HTTP {status}")
    return []


def _check_docker_git_tag(client, docker_version):
    expected_git_tag = f"v{docker_version}"
    has_git_tag = _call_source(
        "Docker git tag", DOCKER_REPO, client.tag_exists, DOCKER_REPO, expected_git_tag
    )
    if has_git_tag:
        return []
    return [
        _drift(
            "Docker",
            "Docker git tag",
            DOCKER_REPO,
            f"git tag {expected_git_tag}",
            "tag not found",
            f"Tag the release commit as {expected_git_tag} in "
            f"{DOCKER_REPO} or re-run publish_docker_images_on_push.yml",
        )
    ]


def _check_docker_readme_pg(client, default_pg_major):
    pkgvars_text = _require_repo_file(
        client, DOCKER_REPO, "pkgvars", "master", "Docker pkgvars"
    )
    expected_pg = release_parsers.parse_pkgvars_text(pkgvars_text).get(
        f"postgres_{default_pg_major}_version"
    )
    if not expected_pg:
        raise _SourceError(
            "Docker pkgvars default PostgreSQL version",
            f"{DOCKER_REPO}@master:pkgvars",
            f"postgres_{default_pg_major}_version not found",
        )

    readme_text = _require_repo_file(
        client, DOCKER_REPO, "README.md", "master", "Docker README.md"
    )
    found_versions = README_PG_VERSION_RE.findall(readme_text)
    if not found_versions:
        raise _SourceError(
            "Docker README default PostgreSQL version",
            f"{DOCKER_REPO}@master:README.md",
            "no PostgreSQL minor version found in README.md",
        )
    mismatched = sorted({ver for ver in found_versions if ver != expected_pg})
    if not mismatched:
        return []
    return [
        _drift(
            "Docker",
            "Docker README default PostgreSQL version",
            f"{DOCKER_REPO}@master:README.md",
            f"PostgreSQL {expected_pg} "
            f"(from pkgvars postgres_{default_pg_major}_version)",
            ", ".join(f"PostgreSQL {ver}" for ver in mismatched),
            f"Update the default PostgreSQL version in {DOCKER_REPO}@master:"
            f"README.md to {expected_pg}",
        )
    ]


def _check_docker_package_revision(
    docker_tag, docker_revision, default_pg_major, apt_packages
):
    if apt_packages is None:
        return []
    published = _package_revisions(
        apt_packages, default_pg_major, docker_tag.line, docker_tag.version
    )
    if not published or docker_revision >= max(published):
        return []
    latest_rev = max(published)
    return [
        _drift(
            "Docker",
            "Docker Citus package revision",
            f"{DOCKER_REPO}@master:Dockerfile",
            f"{docker_tag.version}.citus-{latest_rev}",
            f"{docker_tag.version}.citus-{docker_revision}",
            f"Run update_version.yml on {DOCKER_REPO}@master for "
            f"v{docker_tag.version} with package_revision={latest_rev}",
        )
    ]


def check_docker(client, stable_tags, newest_stable, http_get, apt_packages=None):
    """Check Docker version, package revision, Docker Hub, git tag, and README PG."""
    loaded, load_items = _read_source("Docker", _load_docker_release, client)
    if load_items:
        return load_items

    dockerfile_text, docker_version, docker_revision = loaded
    docker_tag = release_parsers.parse_dockerfile_version(docker_version)
    items = []

    if newest_stable is not None:
        items.extend(_check_docker_version_rule(docker_tag, stable_tags, newest_stable))
    if not docker_tag.is_prerelease:
        items.extend(
            _capture_source("Docker", _check_docker_hub_tag, http_get, docker_version)
        )
        items.extend(
            _capture_source("Docker", _check_docker_git_tag, client, docker_version)
        )

    from_match = DOCKERFILE_FROM_PG_RE.search(dockerfile_text)
    if not from_match:
        items.append(
            _cannot_check(
                "Docker",
                "Docker default PostgreSQL major",
                f"{DOCKER_REPO}@master:Dockerfile",
                "could not find FROM postgres:<version>",
            )
        )
    else:
        default_pg_major = from_match.group("major")
        if not docker_tag.is_prerelease:
            items.extend(
                _check_docker_package_revision(
                    docker_tag, docker_revision, default_pg_major, apt_packages
                )
            )
        items.extend(
            _capture_source("Docker", _check_docker_readme_pg, client, default_pg_major)
        )

    return items


def _the_process_branch_sort_key(branch):
    if branch == "master":
        return (0, 0, 0)
    match = THE_PROCESS_LINE_BRANCH_RE.match(branch)
    major = int(match.group(1))
    minor = int(match.group(2) or 0)
    return (1, -major, -minor)


def _load_latest_tools_tag(client):
    raw_tags = _call_source(
        "tools release tags", TOOLS_REPO, client.list_tags, TOOLS_REPO
    )
    release_tags = [
        ((int(m.group(1)), int(m.group(2)), int(m.group(3))), tag)
        for tag in raw_tags
        if (m := TOOLS_RELEASE_TAG_RE.match(tag))
    ]
    if not release_tags:
        raise _SourceError("tools release tags", TOOLS_REPO, "no vX.Y.Z tags found")
    return max(release_tags, key=lambda pair: pair[0])[1]


def _check_tools_pin(client, repo, branch, latest_tools_tag):
    where = f"{repo}@{branch}:{SETUP_TOOLS_ACTION_PATH}"
    content = _require_repo_file(
        client, repo, SETUP_TOOLS_ACTION_PATH, branch, f"setup-tools pin in {repo}"
    )
    match = SETUP_TOOLS_PIN_RE.search(content)
    if not match:
        raise _SourceError(
            f"setup-tools pin in {repo}", where, "setup-tools reference not found"
        )
    pinned_ref = match.group(1)
    if pinned_ref == latest_tools_tag:
        return []
    return [
        _drift(
            "Tools",
            f"setup-tools pin in {repo}",
            where,
            latest_tools_tag,
            pinned_ref,
            f"Update {SETUP_TOOLS_ACTION_PATH} on {repo}@{branch} to "
            f"{latest_tools_tag}",
        )
    ]


def check_tools_pins(client):
    """Verify setup-tools action pins in packaging and docker match newest tools tag."""
    latest_tools_tag, load_items = _read_source("Tools", _load_latest_tools_tag, client)
    if load_items:
        return load_items

    items = []
    for repo, branch in ((PACKAGING_REPO, "develop"), (DOCKER_REPO, "master")):
        items.extend(
            _capture_source(
                "Tools", _check_tools_pin, client, repo, branch, latest_tools_tag
            )
        )
    return items


def _check_upgrade_from_branch(branch, versions, stable_by_major):
    where = f"{THE_PROCESS_REPO}@{branch}:versions.json"
    upgrade_from = versions.get("upgrade_from") or {}

    items = []
    for pg_major in sorted(upgrade_from, key=int):
        # Group by Citus major so older upgrade baselines alongside an entry
        # from that major's newest minor are allowed.
        by_citus_major = {}
        for raw_tag in upgrade_from[pg_major]:
            parsed = release_parsers.parse_citus_tag(str(raw_tag))
            if parsed is None:
                items.append(
                    _cannot_check(
                        "the-process upgrade_from",
                        f"upgrade_from entry for PG {pg_major} on {branch}",
                        where,
                        f"unrecognized Citus tag {raw_tag!r}",
                    )
                )
                continue
            by_citus_major.setdefault(parsed.major, []).append(parsed)

        for citus_major in sorted(by_citus_major):
            entries = by_citus_major[citus_major]
            prereleases = [tag for tag in entries if tag.is_prerelease]
            stables = [tag for tag in entries if not tag.is_prerelease]
            newest_stable = stable_by_major.get(citus_major)
            if newest_stable is None:
                items.append(
                    _cannot_check(
                        "the-process upgrade_from",
                        f"upgrade_from entry for PG {pg_major} on {branch}",
                        where,
                        f"no stable Citus {citus_major}.x tag found",
                    )
                )
                continue
            expected_minor = f"v{newest_stable.line}.x"
            newest_in_list = (
                max(stables, key=lambda tag: tag.release_tuple) if stables else None
            )
            stable_mismatch = newest_in_list is not None and (
                newest_in_list.minor != newest_stable.minor
                or newest_in_list.release_tuple > newest_stable.release_tuple
            )
            if prereleases or newest_in_list is None or stable_mismatch:
                found_tags = [tag.tag for tag in prereleases]
                if stable_mismatch:
                    found_tags.append(newest_in_list.tag)
                items.append(
                    _drift(
                        "the-process upgrade_from",
                        f"upgrade_from tag for PostgreSQL {pg_major} "
                        f"(Citus {citus_major}.x) on {branch}",
                        where,
                        f"stable {expected_minor} (newest: {newest_stable.tag})",
                        ", ".join(found_tags),
                        f"Update upgrade_from for PostgreSQL {pg_major} in "
                        f"{where} so Citus {citus_major}.x uses stable tags "
                        f"covering {expected_minor}",
                    )
                )
    return items


def check_the_process_upgrade_from(client, stable_by_major, the_process_cache):
    """Verify upgrade_from covers the newest minor per listed Citus major."""
    all_branches, load_items = _read_source(
        "the-process upgrade_from",
        _call_source,
        "the-process branch list",
        THE_PROCESS_REPO,
        client.list_branches,
        THE_PROCESS_REPO,
    )
    if load_items:
        return load_items

    line_branches = sorted(
        (b for b in all_branches if THE_PROCESS_LINE_BRANCH_RE.match(b)),
        key=_the_process_branch_sort_key,
    )

    items = []
    for branch in line_branches:
        already_loaded = branch in the_process_cache
        line = _load_the_process_line(client, branch, the_process_cache)
        where = f"{THE_PROCESS_REPO}@{branch}:versions.json"

        if line.missing_file and branch != "master":
            continue
        if line.versions is None:
            if not already_loaded:
                reason = "versions.json not found" if line.missing_file else line.error
                items.append(
                    _cannot_check(
                        "the-process upgrade_from",
                        f"the-process versions on {branch}",
                        where,
                        reason,
                    )
                )
            continue

        if stable_by_major:
            items.extend(
                _check_upgrade_from_branch(branch, line.versions, stable_by_major)
            )

    return items


def run_all_checks(client, citus_repo=CITUS_REPO, http_get=default_http_get):
    """Run all weekly release drift checks and return the list of DriftItem findings."""
    tag_info, items = _read_source("General", _load_citus_tags, client, citus_repo)
    stable_tags, stable_by_major, newest_stable = tag_info or ([], {}, None)

    branch_configs, discovery_items = discover_citus_branch_configs(client, citus_repo)
    items.extend(discovery_items)

    apt_packages = None
    if stable_by_major:
        apt_packages, apt_items = _read_source(
            "Packages", _fetch_apt_packages, http_get
        )
        items.extend(apt_items)

    the_process_cache = {}
    items.extend(
        check_ci_versions(client, citus_repo, branch_configs, the_process_cache)
    )
    items.extend(check_devcontainers(client, citus_repo, branch_configs))
    items.extend(check_packages(branch_configs, stable_by_major, apt_packages))
    items.extend(check_pgxn(newest_stable, http_get))
    items.extend(
        check_docker(client, stable_tags, newest_stable, http_get, apt_packages)
    )
    items.extend(check_tools_pins(client))
    items.extend(
        check_the_process_upgrade_from(client, stable_by_major, the_process_cache)
    )
    return items


def render_report(items):
    """Render drift findings as a Markdown issue body."""
    drift_count = sum(1 for item in items if not item.could_not_check)
    unreadable_count = sum(1 for item in items if item.could_not_check)

    lines = [
        "Automated weekly check of Citus release versions across `citus`, "
        "`the-process`, `packaging`, `docker`, `tools`, packagecloud, PGXN, "
        "and Docker Hub.",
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
