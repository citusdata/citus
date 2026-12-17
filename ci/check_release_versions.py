#!/usr/bin/env python3

"""Check release intent independently of configure's control-file-derived version."""

import re
from pathlib import Path

EXTENSIONS = {
    "citus": Path("src/backend/distributed"),
    "citus_columnar": Path("src/backend/columnar"),
}


def check_release_versions(root):
    product = re.search(
        r"^AC_INIT\(\[Citus\], \[(\d+)\.(\d+)(?:\.\d+|devel|beta\d+|rc\d+)?\]\)$",
        (root / "configure.ac").read_text(),
        re.MULTILINE,
    )
    if product is None:
        raise ValueError(
            "Cannot determine product major.minor from configure.ac AC_INIT"
        )
    product_version = tuple(map(int, product.groups()))
    defaults = {}
    incoming = {}
    errors = []
    for extension, directory in EXTENSIONS.items():
        control = root / directory / f"{extension}.control"
        match = re.search(
            r"^default_version\s*=\s*'(\d+\.\d+-\d+)'",
            control.read_text(),
            re.MULTILINE,
        )
        if match is None:
            raise ValueError(f"Cannot determine SQL default_version from {control}")
        version = match[1]
        defaults[extension] = version
        if tuple(map(int, version.split("-")[0].split("."))) != product_version:
            errors.append(
                f"{extension}: product {'.'.join(map(str, product_version))} "
                f"but SQL default_version is {version}; minor/development releases "
                "must advance SQL versions and supply upgrade/downgrade migrations. "
                "Product patch releases may retain the SQL version."
            )

        incoming[extension] = set()
        for migration in (root / directory / "sql").glob(
            f"{extension}--*--{version}.sql"
        ):
            source = migration.name.split("--")[1]
            incoming[extension].add(source)
            reverse = (
                migration.parent
                / "downgrades"
                / f"{extension}--{version}--{source}.sql"
            )
            if not reverse.is_file():
                errors.append(
                    f"Missing downgrade migration: {reverse.relative_to(root)}"
                )
        if not incoming[extension]:
            errors.append(f"{extension}: no upgrade migration reaches {version}")

    if len(set(defaults.values())) != 1:
        errors.append(f"Citus and columnar SQL defaults must match: {defaults}")
    if incoming["citus"] != incoming["citus_columnar"]:
        errors.append(
            "Citus and columnar must have matching transitions into their default "
            f"versions: {incoming}"
        )
    return errors


if __name__ == "__main__":
    errors = check_release_versions(Path(__file__).resolve().parents[1])
    if errors:
        raise SystemExit("\n".join(errors))
