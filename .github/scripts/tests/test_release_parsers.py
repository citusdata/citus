"""Tests checking the copied reading rules against current repo file formats."""

import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import release_parsers  # noqa: E402

# Excerpt from citusdata/docker@master:Dockerfile.
CURRENT_DOCKERFILE = """\
# This file is auto generated from it's template,
# see citusdata/tools/packaging_automation/templates/docker/latest/latest.tmpl.dockerfile.
FROM postgres:18.7
ARG VERSION=15.0.0
LABEL maintainer="Citus Data https://citusdata.com" \\
      org.label-schema.version=${VERSION}

ENV CITUS_VERSION=${VERSION}.citus-2

# install Citus
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
"""

# Current citusdata/docker@master:pkgvars.
CURRENT_DOCKER_PKGVARS = """\
postgres_19_version=19.0
postgres_18_version=18.7
postgres_17_version=17.12
"""

# Current citusdata/packaging@all-citus:pkgvars.
CURRENT_PACKAGING_PKGVARS = """\
pkgname=citus
pkgdesc='Citus (Open-Source)'
pkglatest=15.0.0.citus-2
nightlyref=main
versioning=fancy
"""

# Sample from citusdata/citus git tags (stable, prerelease, and non-release tags).
CURRENT_CITUS_TAGS = [
    "v15.0.0",
    "v14.10.0",
    "v14.2.0",
    "v14.4.1",
    "v13.6.0",
    "v12.1.18",
    "v11.0.1_beta",
    "v9.2.3-DO-NOT-INSTALL",
    "v6.1.0-rc2",
]

# Excerpt from packagecloud Debian trixie Packages index.
CURRENT_APT_INDEX = """\
Package: postgresql-18-citus-15.0
Version: 15.0.0.citus-1
Architecture: amd64

Package: postgresql-18-citus-15.0
Version: 15.0.0.citus-2
Architecture: amd64

Package: postgresql-17-citus-14.4
Version: 14.4.1.citus-1
Architecture: amd64
"""


class ReleaseParsersTests(unittest.TestCase):
    def test_parses_current_docker_dockerfile(self):
        version, revision = release_parsers.parse_dockerfile_release(CURRENT_DOCKERFILE)
        self.assertEqual(version, "15.0.0")
        self.assertEqual(revision, 2)

        for candidate in ("15.0.0-rc.1", "15.0.0_beta1", "15.0.0-beta", "15.0.0_rc.2"):
            with self.subTest(version=candidate):
                dockerfile = (
                    f"ARG VERSION={candidate}\nENV CITUS_VERSION=${{VERSION}}.citus-1\n"
                )
                self.assertEqual(
                    release_parsers.parse_dockerfile_release(dockerfile),
                    (candidate, 1),
                )

        for bad_dockerfile in (
            "FROM postgres:18.7\n",
            "ARG VERSION=15.0.0\nARG VERSION=15.0.1\n"
            "ENV CITUS_VERSION=${VERSION}.citus-1\n",
            "ARG VERSION=15.0.0-alpha1\nENV CITUS_VERSION=${VERSION}.citus-1\n",
            "ARG VERSION=015.0.0\nENV CITUS_VERSION=${VERSION}.citus-1\n",
        ):
            with self.subTest(bad_dockerfile=bad_dockerfile):
                with self.assertRaises(ValueError):
                    release_parsers.parse_dockerfile_release(bad_dockerfile)

    def test_parses_current_pkgvars_files(self):
        self.assertEqual(
            release_parsers.parse_pkgvars_text(CURRENT_DOCKER_PKGVARS),
            {
                "postgres_19_version": "19.0",
                "postgres_18_version": "18.7",
                "postgres_17_version": "17.12",
            },
        )
        self.assertEqual(
            release_parsers.parse_pkgvars_text(CURRENT_PACKAGING_PKGVARS),
            {
                "pkgname": "citus",
                "pkgdesc": "Citus (Open-Source)",
                "pkglatest": "15.0.0.citus-2",
                "nightlyref": "main",
                "versioning": "fancy",
            },
        )

    def test_parses_current_citus_tags_numerically_and_rejects_dashes(self):
        beta = release_parsers.parse_citus_tag("v11.0.1_beta")
        self.assertIsNotNone(beta)
        self.assertTrue(beta.is_prerelease)

        for rejected in ("v6.1.0-rc2", "v15.0.0-beta1", "v9.2.3-DO-NOT-INSTALL"):
            self.assertIsNone(release_parsers.parse_citus_tag(rejected))

        parsed_stables = [
            parsed
            for raw in CURRENT_CITUS_TAGS
            if (parsed := release_parsers.parse_citus_tag(raw))
            and not parsed.is_prerelease
        ]
        ordered = [ver.tag for ver in sorted(parsed_stables, key=lambda v: v.sort_key)]
        self.assertEqual(
            ordered,
            ["v12.1.18", "v13.6.0", "v14.2.0", "v14.4.1", "v14.10.0", "v15.0.0"],
        )

    def test_parses_current_packagecloud_apt_index(self):
        packages = release_parsers.parse_apt_packages_index(CURRENT_APT_INDEX)
        self.assertEqual(
            packages,
            {
                "postgresql-18-citus-15.0": {"15.0.0.citus-1", "15.0.0.citus-2"},
                "postgresql-17-citus-14.4": {"14.4.1.citus-1"},
            },
        )


if __name__ == "__main__":
    unittest.main()
