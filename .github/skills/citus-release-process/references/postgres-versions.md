# PostgreSQL versions and CI images

This guide covers updating PostgreSQL minor versions and CI container images in `citusdata/the-process`, syncing those versions into `citusdata/citus`, handling the weekly security sync, changing supported PostgreSQL majors, and splitting release lines.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before starting any build or sync workflow or pushing commits, and never move or delete a published git tag).

## Files and ownership

- `versions.json` at the root of each branch in `citusdata/the-process` (such as `master`, `release-14`, `release-13`, `release-12`) is the source of truth for that line's CI container images. The image build workflow `.github/workflows/build-test-images.yml` and its helper script `.github/scripts/versions.py` in `the-process` read it.
- `.github/ci-versions.json` in `citusdata/citus` (on `main` and each supported `release-X.Y` branch) stores the versions that Citus CI runs against. In addition to the synced fields from `versions.json`, it stores three tracking fields: `the_process_branch` (which `the-process` branch this `citus` branch follows), `the_process_sha` (the 40-character commit SHA in `the-process` that built the images), and `image_suffix` (the tag suffix `-v<first 7 chars>` for release builds or `-dev-<first 7 chars>` for preview builds). The shared action `.github/actions/load-ci-versions/action.yml` (backed by `.github/scripts/ci_versions.py`) reads it for `build_and_test.yml`, `packaging-test-pipelines.yml`, `nightly_arm64.yml`, `nightly_cassert.yml`, `asan.yml`, and `codeql.yml`. `citus` is the only writer of `.github/ci-versions.json`.
- `.devcontainer/Dockerfile` in `citusdata/citus` installs PostgreSQL using the `pgenv` version manager (`pgenv build` and `pgenv switch` lines), which stay in sync with `.github/ci-versions.json`.

### Fields in `the-process` `versions.json`

| Field | Meaning |
|---|---|
| `line` | Name of this `the-process` branch (for example `"master"` or `"release-14"`). |
| `postgres` | Map of PostgreSQL major to exact version (for example `{"17": "17.12", "18": "18.7", "19": "19.0"}`). Prereleases omit `~` (for example `"19rc1"`). |
| `default_pg_major` | Default PostgreSQL major used by Citus workflows such as `codeql.yml` and by `pgenv switch` in `.devcontainer/Dockerfile`. |
| `upgrade_test_pg` | PostgreSQL majors that build the Citus upgrade test images (`citusupgradetester`) and run Citus upgrade tests (a new PostgreSQL major with no prior Citus release is excluded). |
| `upgrade_from` | Map of PostgreSQL major to prior Citus release tags baked into upgrade test images. **Latest minor rule**: for each Citus major listed under a PostgreSQL major, the newest tag must be from that Citus major's latest minor version; any patch of that minor is valid, and older baseline tags may stay in the list. |
| `style_checker_tools_version` | Version tag of the style checker tools image. |

## Normal PostgreSQL minor bump or style checker update

1. Open a PR against the target branch in `citusdata/the-process` updating `versions.json`. Validate it locally with `python3 .github/scripts/versions.py validate versions.json`.
2. When the PR merges, `build-test-images.yml` builds and pushes the CI images to GitHub Container Registry (`ghcr.io/citusdata/`) with suffix `-v<first 7 chars of the-process SHA>` and sends the `citus-ci-images-ready` repository dispatch event to `citusdata/citus`.
3. In `citusdata/citus`, the version sync workflow `.github/workflows/sync-ci-versions.yml` (backed by `.github/scripts/sync_ci_versions.py`) finds every `citus` branch (`main` and `release-X.Y`) whose `.github/ci-versions.json` sets `the_process_branch` to that line. It verifies every required image exists in `ghcr.io/citusdata/`, refuses to move `the_process_sha` backwards, refuses changes to the set of PostgreSQL majors, and opens or updates one PR on branch `automation/ci-versions-<citus-branch>` updating `.github/ci-versions.json` and the PostgreSQL `pgenv` lines in `.devcontainer/Dockerfile`.
4. Review CI on each sync PR and merge it.

Docker's PostgreSQL minor versions are stored separately in `citusdata/docker` `pkgvars`; see [docker.md](docker.md).

## Pushing fixes onto an open sync PR

If a PostgreSQL minor bump breaks a Citus test or needs a code adjustment, push your fix commits directly onto the open `automation/ci-versions-<citus-branch>` PR branch.

When a newer `the-process` commit triggers `sync-ci-versions.yml` while that PR is open, the sync checks out the existing PR branch instead of recreating it from the base branch. It updates only the sync-owned fields in `.github/ci-versions.json` and the PostgreSQL `pgenv` lines in `.devcontainer/Dockerfile`, commits on top, refreshes the PR title and body, and pushes normally. Human commits to other files and other devcontainer lines remain intact, while sync-owned fields take the newer sync values.

## Manual reruns

Ask the user before running either workflow:

```bash
# Rebuild CI images and re-notify citus from the-process
gh workflow run build-test-images.yml \
  --repo citusdata/the-process \
  --ref master

# Replay a release sync event directly in citus
gh workflow run sync-ci-versions.yml \
  --repo citusdata/citus \
  --ref main \
  -f event_type=citus-ci-images-ready \
  -f line=master \
  -f sha=<40-char-the-process-sha> \
  -f tag_suffix=-v<first-7-chars>
```

## Weekly dependency and security sync

The weekly sync workflow `.github/workflows/dependency-security-sync.yml` on `citusdata/the-process` (`master`) runs every Sunday at 02:00 UTC (and supports manual runs via optional input `citus_ref`, default `main`).

1. It reads open Dependabot security alerts in `citusdata/citus`, updates the Python test dependency files (`src/test/regress/Pipfile`, `Pipfile.lock`, and the matching `.devcontainer/` copies), and opens or updates a draft PR on branch `automation/dependency-security-sync` in `citusdata/citus`.
2. It regenerates the Python `requirements.txt` files for the four `the-process` test images (`citusupgradetester`, `failtester`, `pgupgradetester`, `stylechecker`) and opens or updates a draft PR on branch `automation/dependency-security-sync` in `citusdata/the-process`.
3. Pushing `automation/dependency-security-sync` in `citusdata/the-process` triggers `build-test-images.yml`, which builds preview images tagged `-dev-<first 7 chars>` and sends the `citus-ci-branch-sync` repository dispatch event to `citusdata/citus`. In `citusdata/citus`, `sync-ci-versions.yml` updates only `image_suffix` on the open `automation/dependency-security-sync` PR branch so Citus CI tests the preview images before `the-process` merges (if no `automation/dependency-security-sync` PR is open in `citus`, the event makes no changes).
4. When the `the-process` security PR merges to `master` and triggers `citus-ci-images-ready`, if an open `automation/dependency-security-sync` PR targets that `citus` branch and only container images changed (`postgres`, `default_pg_major`, `upgrade_test_pg`, and `style_checker_tools_version` all match the base branch), `sync-ci-versions.yml` updates that existing security PR with the `-v<7>` release suffix instead of opening a second PR.
5. After the `the-process` PR merges, `.github/workflows/dependency-security-post-merge.yml` in `the-process` closes the superseded Dependabot PRs in `citusdata/the-process` (`citus` Dependabot PRs stay open until the `citus` PR merges).

To trigger the weekly security sync manually (ask the user first):

```bash
gh workflow run dependency-security-sync.yml \
  --repo citusdata/the-process \
  --ref master \
  -f citus_ref=main
```

## Adding or removing a PostgreSQL major

`sync-ci-versions.yml` refuses changes to the set of PostgreSQL majors because adding or dropping a major requires code, test, or workflow changes in `citus`.

1. Merge the updated `versions.json` (and any image Dockerfile updates) in `citusdata/the-process` so `build-test-images.yml` pushes the new images to `ghcr.io/citusdata/`.
2. Open a manual PR in `citusdata/citus` updating `.github/ci-versions.json` (`the_process_sha`, `image_suffix`, `postgres`, `default_pg_major`, `upgrade_test_pg`), `.devcontainer/Dockerfile`, and any affected Citus code, regression schedules, or workflow definitions (specifically `build_and_test.yml` per-major outputs and matrices, `packaging-test-pipelines.yml` per-major exclusions, and `nightly_arm64.yml` if its PostgreSQL subset changes). `.github/actions/load-ci-versions/action.yml` builds outputs dynamically and does not need editing.

## Starting a release line and splitting a shared `the-process` line

When a new `release-X.Y` branch is created from `citus` `main`, it starts with `main`'s `.github/ci-versions.json` (`"the_process_branch": "master"`). Two `citus` branches (`main` and `release-X.Y`) can share `the-process` `master` while they support the exact same PostgreSQL majors; `sync-ci-versions.yml` opens a separate sync PR for each branch.

When `main` is ready to add or drop a PostgreSQL major without changing `release-X.Y`:

1. Create branch `release-X` from `master` in `citusdata/the-process`, change `"line"` in its `versions.json` to `"release-X"`, and let `build-test-images.yml` publish release images for `release-X`.
2. Open a PR on `citus` `release-X.Y` updating `the_process_branch` to `"release-X"` together with the new `the_process_sha` and `image_suffix`.
3. Update `the-process` `master` for `main`'s new PostgreSQL majors.
