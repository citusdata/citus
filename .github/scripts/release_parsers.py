"""Small file and tag parsers used by the weekly release drift check.

Each parser is a small copy of an existing rule owned by another Citus repo
so the drift check stays self-contained inside citusdata/citus.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

# Copied from citusdata/packaging scripts/citus_versions.py (owner).
CITUS_TAG_RE = re.compile(
    r"^v(?P<major>\d+)\.(?P<minor>\d+)\.(?P<patch>\d+)"
    r"(?:_(?P<stage>[A-Za-z][A-Za-z0-9]*))?$"
)

# Copied from citusdata/tools packaging_automation/common_validations.py
# CITUS_SOURCE_TAG_PATTERN (owner), without the leading "v".
DOCKERFILE_VERSION_VALUE_RE = re.compile(
    r"^(?P<major>0|[1-9]\d*)\.(?P<minor>0|[1-9]\d*)\.(?P<patch>0|[1-9]\d*)"
    r"(?:[-_](?P<stage>(?:beta|rc)(?:\.?\d+)?))?$",
    re.ASCII,
)

# Copied from citusdata/tools packaging_automation/docker_release_policy.py (owner).
DOCKERFILE_ARG_VERSION_LINE_RE = re.compile(
    r"^ARG[ \t]+VERSION(?:=|[ \t]|\r?$).*$", re.MULTILINE
)
DOCKERFILE_ARG_VERSION_RE = re.compile(r"^ARG[ \t]+VERSION=(?P<version>\S+)[ \t]*\r?$")
DOCKERFILE_ENV_CITUS_LINE_RE = re.compile(
    r"^ENV[ \t]+CITUS_VERSION(?:=|[ \t]|\r?$).*$", re.MULTILINE
)
DOCKERFILE_ENV_CITUS_RE = re.compile(
    r"^ENV[ \t]+CITUS_VERSION=\$\{VERSION\}\.citus-(?P<revision>[1-9]\d*)[ \t]*\r?$",
    re.ASCII,
)


@dataclass(frozen=True)
class CitusVersion:
    """Parsed Citus release tag."""

    tag: str
    major: int
    minor: int
    patch: int
    stage: str | None = None

    @property
    def version(self):
        return self.tag.removeprefix("v")

    @property
    def base_version(self):
        return f"{self.major}.{self.minor}.{self.patch}"

    @property
    def line(self):
        return f"{self.major}.{self.minor}"

    @property
    def is_prerelease(self):
        return self.stage is not None

    @property
    def release_tuple(self):
        return (self.major, self.minor, self.patch)

    @property
    def sort_key(self):
        return (self.major, self.minor, self.patch, 0 if self.is_prerelease else 1)


def parse_citus_tag(tag):
    """Parse a Citus git tag into a CitusVersion, or return None if unrecognized.

    Copied from citusdata/packaging scripts/citus_versions.py (owner).
    """
    match = CITUS_TAG_RE.match(tag.strip())
    if not match:
        return None
    return CitusVersion(
        tag=tag.strip(),
        major=int(match.group("major")),
        minor=int(match.group("minor")),
        patch=int(match.group("patch")),
        stage=match.group("stage"),
    )


def parse_dockerfile_version(version):
    """Parse an ARG VERSION value from a Citus Dockerfile into a CitusVersion.

    Copied from citusdata/tools packaging_automation/common_validations.py
    parse_citus_source_tag (owner).
    """
    match = DOCKERFILE_VERSION_VALUE_RE.fullmatch(version)
    if not match:
        return None
    return CitusVersion(
        tag=f"v{version}",
        major=int(match.group("major")),
        minor=int(match.group("minor")),
        patch=int(match.group("patch")),
        stage=match.group("stage"),
    )


def parse_dockerfile_release(dockerfile_text):
    """Return (version, package_revision) from a Citus Dockerfile.

    Copied from citusdata/tools packaging_automation/docker_release_policy.py (owner).
    """
    arg_lines = DOCKERFILE_ARG_VERSION_LINE_RE.findall(dockerfile_text)
    if len(arg_lines) != 1:
        raise ValueError(f"Expected 1 ARG VERSION line, found {len(arg_lines)}")
    arg_match = DOCKERFILE_ARG_VERSION_RE.match(arg_lines[0])
    if not arg_match:
        raise ValueError(f"Unrecognized ARG VERSION line: {arg_lines[0]!r}")
    version = arg_match.group("version")
    if parse_dockerfile_version(version) is None:
        raise ValueError(f"Invalid Citus version in ARG VERSION: {version!r}")

    env_lines = DOCKERFILE_ENV_CITUS_LINE_RE.findall(dockerfile_text)
    if len(env_lines) != 1:
        raise ValueError(f"Expected 1 ENV CITUS_VERSION line, found {len(env_lines)}")
    env_match = DOCKERFILE_ENV_CITUS_RE.match(env_lines[0])
    if not env_match:
        raise ValueError(f"Unrecognized ENV CITUS_VERSION line: {env_lines[0]!r}")

    return version, int(env_match.group("revision"))


def parse_pkgvars_text(text):
    """Parse shell-style key=value pairs from a pkgvars file.

    Copied from citusdata/packaging scripts/citus_versions.py (owner).
    """
    values = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip("'\"")
    return values


def parse_apt_packages_index(text):
    """Parse a Debian Packages index into {package_name: {version, ...}}.

    Copied from citusdata/tools packaging_automation/docker_release_policy.py (owner).
    """
    packages = {}
    for block in re.split(r"\r?\n\r?\n", text.strip()):
        name = None
        version = None
        for line in block.splitlines():
            if line.startswith("Package:"):
                name = line.split(":", 1)[1].strip()
            elif line.startswith("Version:"):
                version = line.split(":", 1)[1].strip()
        if name and version:
            packages.setdefault(name, set()).add(version)
    return packages
