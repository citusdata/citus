"""Load .github/ci-versions.json and build GitHub Actions outputs."""

import argparse
import json
import os
import re
from pathlib import Path


def _require_text(data, field_name):
    value = data.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing or empty {field_name}: {value!r}")
    return value


def parse_postgres_versions(raw):
    """Validate and numerically sort a mapping of PG major to full PG version."""
    if not isinstance(raw, dict) or not raw:
        raise ValueError("postgres must be a non-empty JSON object")

    parsed = {}
    for major, version in raw.items():
        if not isinstance(major, str) or not major.isdigit():
            raise ValueError(f"Invalid PostgreSQL major key: {major!r}")
        if not isinstance(version, str) or not version or "~" in version:
            raise ValueError(
                f"Invalid PostgreSQL version for {major}: {version!r} "
                "(store prereleases without '~', e.g. '19rc1')"
            )
        match = re.match(r"[0-9]+", version)
        if not match or match.group(0) != major:
            raise ValueError(
                f"PostgreSQL version {version!r} does not match major {major!r}"
            )
        parsed[major] = version

    return {major: parsed[major] for major in sorted(parsed, key=int)}


def parse_upgrade_test_pg(raw, postgres):
    """Validate and numerically sort PG majors used for Citus upgrade tests."""
    if not isinstance(raw, list):
        raise ValueError("upgrade_test_pg must be a JSON array of PostgreSQL majors")

    majors = []
    for major in raw:
        if not isinstance(major, str) or major not in postgres:
            raise ValueError(
                f"upgrade_test_pg entry {major!r} is not in postgres keys "
                f"{list(postgres)}"
            )
        if major not in majors:
            majors.append(major)
    return sorted(majors, key=int)


def parse_ci_versions(data):
    """Validate a parsed .github/ci-versions.json object."""
    if not isinstance(data, dict):
        raise ValueError("ci-versions.json must contain a JSON object")

    postgres = parse_postgres_versions(data.get("postgres"))
    default_pg_major = _require_text(data, "default_pg_major")
    if default_pg_major not in postgres:
        raise ValueError(
            f"default_pg_major {default_pg_major!r} is not in postgres keys "
            f"{list(postgres)}"
        )
    upgrade_test_pg = parse_upgrade_test_pg(data.get("upgrade_test_pg"), postgres)

    return {
        "the_process_branch": _require_text(data, "the_process_branch"),
        "the_process_sha": _require_text(data, "the_process_sha"),
        "image_suffix": _require_text(data, "image_suffix"),
        "postgres": postgres,
        "default_pg_major": default_pg_major,
        "upgrade_test_pg": upgrade_test_pg,
        "style_checker_tools_version": _require_text(
            data, "style_checker_tools_version"
        ),
    }


def load_ci_versions(path):
    """Read and validate a ci-versions.json file from disk."""
    raw_text = Path(path).read_text(encoding="utf-8")
    return parse_ci_versions(json.loads(raw_text))


def select_majors(postgres, majors_csv=""):
    """Select all or a comma-separated subset of PG majors in numeric order."""
    if not majors_csv or not majors_csv.strip():
        return sorted(postgres, key=int)

    selected = []
    for token in majors_csv.split(","):
        major = token.strip()
        if major not in postgres:
            raise ValueError(
                f"Requested major {major!r} is not in available majors "
                f"{list(postgres)}"
            )
        if major not in selected:
            selected.append(major)

    return sorted(selected, key=int)


def build_upgrade_pairs(postgres):
    """Build ordered PG upgrade pairs, adjacent upgrades first then wider jumps."""
    items = [(major, postgres[major]) for major in sorted(postgres, key=int)]
    pairs = []
    for gap in range(1, len(items)):
        for index in range(len(items) - gap):
            old_major, old_full = items[index]
            new_major, new_full = items[index + gap]
            pairs.append(
                {
                    "old": old_major,
                    "old_full": old_full,
                    "new": new_major,
                    "new_full": new_full,
                }
            )
    return pairs


def build_action_outputs(config, majors_csv=""):
    """Build the flat and JSON outputs exposed by load-ci-versions."""
    selected_majors = select_majors(config["postgres"], majors_csv)
    selected_postgres = {major: config["postgres"][major] for major in selected_majors}
    pg_by_major = {
        major: {"major": major, "full": selected_postgres[major]}
        for major in selected_majors
    }
    pg_versions = [pg_by_major[major] for major in selected_majors]
    upgrade_majors = [
        major for major in config["upgrade_test_pg"] if major in selected_postgres
    ]
    full_versions = [selected_postgres[major] for major in selected_majors]
    bundle = {
        "pg_majors": [int(major) for major in selected_majors],
        "pg_versions": pg_versions,
        "pg_upgrade_pairs": build_upgrade_pairs(selected_postgres),
        "citus_upgrade_pg": [pg_by_major[major] for major in upgrade_majors],
        "upgrade_test_pg": upgrade_majors,
        "postgres": selected_postgres,
        "pg_by_major": pg_by_major,
    }
    default_pg_major = config["default_pg_major"]
    return {
        "image_suffix": config["image_suffix"],
        "style_checker_tools_version": config["style_checker_tools_version"],
        "default_pg_major": default_pg_major,
        "sql_snapshot_pg_version": config["postgres"][default_pg_major],
        "upgrade_pg_versions": "-".join(full_versions),
        "json": json.dumps(bundle, separators=(",", ":")),
    }


def write_github_output(outputs, output_path):
    """Append single-line key=value entries to a GitHub Actions output file."""
    lines = []
    for key, value in outputs.items():
        if "\n" in value or "\r" in value:
            raise ValueError(f"Multiline GitHub output value for {key!r}")
        lines.append(f"{key}={value}\n")

    with Path(output_path).open("a", encoding="utf-8") as handle:
        handle.writelines(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Load CI versions for GitHub Actions.")
    parser.add_argument("--file", default=".github/ci-versions.json")
    parser.add_argument("--majors", default="")
    parser.add_argument("--github-output", default=os.environ.get("GITHUB_OUTPUT"))
    args = parser.parse_args(argv)

    config = load_ci_versions(args.file)
    outputs = build_action_outputs(config, args.majors)
    if args.github_output:
        write_github_output(outputs, args.github_output)
    else:
        print(json.dumps(outputs, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
