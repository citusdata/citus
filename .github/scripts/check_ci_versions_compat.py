"""Check that load-ci-versions still works on every release branch."""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import ci_versions  # noqa: E402

RELEASE_BRANCH_RE = re.compile(r"\Arelease-([0-9]+)\.([0-9]+)\Z")
DEFAULT_ACTION_PATH = ".github/actions/load-ci-versions/action.yml"
CI_VERSIONS_RELPATH = ".github/ci-versions.json"


def read_action_outputs(action_path):
    """Return output names declared under outputs: in action.yml."""
    text = Path(action_path).read_text(encoding="utf-8")
    match = re.search(
        r"(?m)^outputs:[ \t]*(?:#.*)?\n((?:(?:[ \t]+.*|#.*|)(?:\n|\Z))*)", text
    )
    block = match.group(1) if match else ""
    indent = re.search(r"(?m)^([ \t]+)(?![#\s])", block)
    outputs = (
        re.findall(rf"(?m)^{indent.group(1)}['\"]?([A-Za-z0-9_-]+)['\"]?:", block)
        if indent
        else []
    )
    if not outputs:
        raise ValueError(f"No outputs found in {action_path}")
    return outputs


def _run_git(args, cwd=None):
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"git {args[0]} failed: {detail}")
    return result.stdout


def fetch_release_files(remote="origin", file_path=CI_VERSIONS_RELPATH):
    """List release-X.Y branches on origin (or a remote URL/path) and read file_path."""
    url = (
        _run_git(["remote", "get-url", "origin"]).strip()
        if remote == "origin"
        else remote
    )
    if Path(url).exists():
        url = str(Path(url).resolve())
    with tempfile.TemporaryDirectory() as tmpdir:
        _run_git(["init", "--quiet"], cwd=tmpdir)
        _run_git(["remote", "add", "origin", url], cwd=tmpdir)
        ls_out = _run_git(
            ["ls-remote", "--heads", "origin", "refs/heads/release-*"], cwd=tmpdir
        )
        branches = []
        for line in ls_out.splitlines():
            if "\t" in line:
                ref = line.split("\t", 1)[1]
                name = ref.removeprefix("refs/heads/")
                if ref.startswith("refs/heads/") and RELEASE_BRANCH_RE.match(name):
                    branches.append(name)
        if not branches:
            return {}
        refspecs = [f"refs/heads/{b}:refs/remotes/origin/{b}" for b in branches]
        _run_git(
            [
                "fetch",
                "--quiet",
                "--no-tags",
                "--depth=1",
                "--filter=blob:none",
                "origin",
                *refspecs,
            ],
            cwd=tmpdir,
        )
        files = {}
        for branch in branches:
            ref = f"refs/remotes/origin/{branch}"
            entry = _run_git(["ls-tree", ref, "--", file_path], cwd=tmpdir)
            files[branch] = (
                _run_git(["show", f"{ref}:{file_path}"], cwd=tmpdir)
                if entry.strip()
                else None
            )
        return files


def load_outputs(content, majors=""):
    """Run the ci_versions loader in-process on raw JSON content."""
    config = ci_versions.parse_ci_versions(json.loads(content))
    outputs = ci_versions.build_action_outputs(config, majors)
    ci_versions.write_github_output(outputs, os.devnull)
    return outputs


def check_release_branches(
    branches, read_file, required_outputs, run_loader=load_outputs
):
    """Validate loader outputs for every release-X.Y branch with ci-versions.json."""
    checked = []
    errors = []
    release_branches = sorted(
        (b for b in branches if RELEASE_BRANCH_RE.match(b)),
        key=lambda b: tuple(int(x) for x in RELEASE_BRANCH_RE.match(b).groups()),
    )
    for branch in release_branches:
        content = read_file(branch)
        if content is None:
            continue
        checked.append(branch)
        majors = ""
        while True:
            label = f"{branch} (--majors {majors})" if majors else branch
            try:
                outputs = run_loader(content, majors)
            except Exception as exc:
                errors.append(f"{label}: loader failed: {exc}")
                break
            missing = [
                k for k in required_outputs if not (outputs.get(k) or "").strip()
            ]
            if missing:
                errors.append(
                    f"{label}: missing or empty outputs: {', '.join(missing)}"
                )
                break
            if majors:
                break
            postgres = json.loads(content).get("postgres", {})
            if len(postgres) < 2:
                break
            majors = ",".join(sorted(postgres, key=int)[:2])
    return checked, errors


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check load-ci-versions compatibility across release branches."
    )
    parser.add_argument(
        "--remote",
        default="origin",
        help="Remote URL or local path (defaults to origin).",
    )
    parser.add_argument("--action", default=DEFAULT_ACTION_PATH)
    args = parser.parse_args(argv)

    try:
        required_outputs = read_action_outputs(args.action)
        files = fetch_release_files(args.remote)
        checked, errors = check_release_branches(files, files.get, required_outputs)
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1

    if not checked:
        print(
            f"Notice: no release-X.Y branch contains {CI_VERSIONS_RELPATH} yet; "
            "skipping."
        )
        return 0

    print(f"Checked {len(checked)} release branch(es): {', '.join(checked)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
