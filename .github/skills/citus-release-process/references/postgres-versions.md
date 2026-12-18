# PostgreSQL versions and CI images

This guide covers updating PostgreSQL minor versions and CI container images in `citusdata/the-process`, syncing those versions into `citusdata/citus`, handling the weekly security sync, changing supported PostgreSQL majors, and splitting release lines.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before starting any build or sync workflow or pushing commits, and never move or delete a published git tag).

## PostgreSQL minor release checklist

Follow these steps in order when updating a PostgreSQL minor version (for example `18.7` to `18.8`) across the Citus repositories:

1. **`citusdata/the-process` (every matching branch)**: find every branch (`master` and each `release-*` branch) whose root version file `versions.json` (read by the CI image build workflow `.github/workflows/build-test-images.yml`) lists that PostgreSQL major. List branches and inspect `versions.json` on each one:

   ```bash
   for branch in $(
     gh api --paginate repos/citusdata/the-process/branches --jq '.[].name' \
       | grep -E '^(master|release-[0-9]+(\.[0-9]+)?)$'
   ); do
     if body=$(
       gh api -H "Accept: application/vnd.github.raw+json" \
         "repos/citusdata/the-process/contents/versions.json?ref=${branch}" 2>/dev/null
     ); then
       echo "=== ${branch} ==="
       printf '%s\n' "${body}"
     fi
   done
   ```

   Open one PR per matching branch updating `versions.json`, validate each file locally (on `master`, run `python3 .github/scripts/versions.py validate versions.json`; on a release branch, fetch `versions.py` from `origin/master` first as shown in [Shared version scripts and compatibility checks](#shared-version-scripts-and-compatibility-checks)), and merge.

2. **`citusdata/citus` (automatic sync PRs, before Docker)**: after each `the-process` PR merges, `build-test-images.yml` publishes new CI images and triggers the sync workflow `.github/workflows/sync-ci-versions.yml` in `citusdata/citus`. Review and merge the `automation/ci-versions-<citus-branch>` PR opened for every `citus` branch (`main` and `release-X.Y`) whose `.github/ci-versions.json` (read by Citus CI workflows) follows that `the-process` line. Each sync PR updates `.github/ci-versions.json` and the `pgenv` PostgreSQL installer lines in `.devcontainer/Dockerfile` (the Citus devcontainer setup file). Wait for all required checks on each sync PR (primarily the main build and test workflow `.github/workflows/build_and_test.yml`, which reports the aggregate `CI` check on `main` and `release-13.2` and newer) to pass before updating `citusdata/docker`.
   - If a sync PR shows a real break that needs a Citus code change, push the fix onto the open sync PR (see [Pushing fixes onto an open sync PR](#pushing-fixes-onto-an-open-sync-pr)), and ship it as a normal Citus patch release (see [release.md](release.md)).
   - If the new minor breaks the Citus version currently shipped by `citusdata/docker` (on Docker's current Citus major, so a patch release such as `15.0.1` is needed), do not bump the PostgreSQL version file `pkgvars` in `citusdata/docker` to that minor until the patch packages exist on packagecloud, otherwise the moving Docker images (`latest`, `alpine`, `postgres_NN`) would ship the new PostgreSQL minor with the broken Citus. Ship them together: run the Docker update workflow `.github/workflows/update_version.yml` for the patch tag with `force_docker=true` (patches are skipped by default; see [docker.md#updating-docker-for-a-citus-release-or-forcing-a-patch](docker.md#updating-docker-for-a-citus-release-or-forcing-a-patch)), and bump `pkgvars`, update `README.md` for a minor bump of Docker's default PostgreSQL major, and re-render in the same or the following Docker PR.

3. **`citusdata/docker` (`master`, one PR)**: once all required checks on each Citus sync PR pass (and any needed Citus patch packages are live) and the official Docker Hub `postgres:<X.Y>` image exists, update `pkgvars` (read by the Dockerfile render script) and re-render the generated Dockerfiles using the `update_docker` script from `citusdata/tools` with `--render_only` in one PR (see [docker.md#updating-postgresql-minor-versions-in-docker](docker.md#updating-postgresql-minor-versions-in-docker)). Docker's default PostgreSQL major is the one in the root `Dockerfile` `FROM postgres:<X.Y>` line in `citusdata/docker`, and `alpine/Dockerfile` uses that same major, so a minor bump of Docker's default PostgreSQL major also needs `postgres:<X.Y>-alpine` on Docker Hub and updates to both default PostgreSQL minor mentions in `README.md`. Docker's Debian images install the existing Citus package on top of the new `postgres:<X.Y>` base, and the Alpine image builds the existing Citus release source tag on top of `postgres:<X.Y>-alpine`.

4. **`citusdata/packaging` and `citusdata/tools` (no changes needed)**: Citus OS packages are built per PostgreSQL major, not per minor. On `citusdata/packaging` (`all-citus`), the Debian control template `debian/control.in` produces `postgresql-<major>-citus` packages (suffixed with Citus `<X.Y>` for releases, such as `postgresql-18-citus-15.0`) depending on `postgresql-<major>`, the PostgreSQL version list `debian/pgversions` is overwritten at build time from the PostgreSQL compatibility file `postgres-matrix.yml` with majors only, the RPM spec file `citus.spec` uses majors only, and neither Citus package builds in `citusdata/packaging` nor release scripts in `citusdata/tools` pin any PostgreSQL minor version. PostgreSQL keeps its extension binary interface stable within a major, so (for example) a Citus build for `18.x` loads into any `18.x`. In the rare case that a PostgreSQL minor breaks the extension binary interface, publish a new Citus package revision instead (see [release.md#packaging-content-fix-after-packages-were-uploaded](release.md#packaging-content-fix-after-packages-were-uploaded)). `citusdata/packaging` also has separate Ubuntu 20.04 (focal) build workflows for PostgreSQL itself (`.github/workflows/build-pg-focal.yml`, which outputs workflow artifacts rather than uploading to packagecloud) and focal builds for Citus, PostGIS, and tdigest; they are not part of this checklist, so do not run them unless the user asks, and ask the user who owns them.

5. **Monday drift report check**: the weekly report script `.github/scripts/check_release_drift.py` (run by `.github/workflows/weekly-release-drift.yml` on `citusdata/citus` `main`; see [drift-report.md](drift-report.md)) flags missed `citus` sync PRs (`.github/ci-versions.json` behind `versions.json` on its `the-process` branch), `.devcontainer/Dockerfile` `pgenv` lines that do not match `.github/ci-versions.json`, and `citusdata/docker` `README.md` default PostgreSQL mentions that do not match `citusdata/docker` `pkgvars`. It does not check whether `the-process` `versions.json` or `citusdata/docker` `pkgvars` itself was bumped to a new upstream PostgreSQL minor, so confirm steps 1 and 3 directly.

## Files and ownership

- `versions.json` at the root of each branch in `citusdata/the-process` (such as `master`, `release-14`, `release-13`, `release-12`) is the source of truth for that line's CI container images. `master` owns the shared reusable image build workflow `.github/workflows/reusable-build-test-images.yml` and the helper scripts `.github/scripts/versions.py` and `.github/scripts/notify_citus.py`. On `master`, `.github/workflows/build-test-images.yml` calls `./.github/workflows/reusable-build-test-images.yml`; on release branches, `.github/workflows/build-test-images.yml` is a short stub calling `citusdata/the-process/.github/workflows/reusable-build-test-images.yml@master` (passing `scripts_ref: master`), and release branches carry no copy of `versions.py` or `notify_citus.py`.
- `.github/ci-versions.json` in `citusdata/citus` (on `main` and each supported `release-X.Y` branch) stores the versions that Citus CI runs against. In addition to the synced fields from `versions.json`, it stores three tracking fields: `the_process_branch` (which `the-process` branch this `citus` branch follows), `the_process_sha` (the 40-character commit SHA in `the-process` that built the images), and `image_suffix` (the tag suffix `-v<first 7 chars>` for release builds or `-dev-<first 7 chars>` for preview builds). `main` owns the shared action `.github/actions/load-ci-versions/action.yml` and its script `.github/scripts/ci_versions.py`; workflows on `main` (`build_and_test.yml`, `packaging-test-pipelines.yml`, `nightly_arm64.yml`, `nightly_cassert.yml`, `asan.yml`, and `codeql.yml`) use `./.github/actions/load-ci-versions`, while `release-X.Y` branches carry only `.github/ci-versions.json` and call `citusdata/citus/.github/actions/load-ci-versions@main` (with no local copy of the action or scripts). `citus` is the only writer of `.github/ci-versions.json`.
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

## Shared version scripts and compatibility checks

Release branches in `citusdata/citus` and `citusdata/the-process` do not carry their own copies of the version scripts:

- `citus` `release-X.Y` workflows call `citusdata/citus/.github/actions/load-ci-versions@main`.
- `the-process` `release-*` branches call `citusdata/the-process/.github/workflows/reusable-build-test-images.yml@master` (passing `scripts_ref: master` so the reusable workflow restores `.github/scripts` from `master`).

Two CI checks prevent changes on `main` or `master` from breaking older release lines:

- On `citusdata/citus` `main`, the `check-ci-versions-compat` job in `.github/workflows/build_and_test.yml` (backed by `.github/scripts/check_ci_versions_compat.py` and required by the aggregate `CI` gate job) runs `main`'s loader against `.github/ci-versions.json` on every `release-X.Y` branch and verifies every output declared in `.github/actions/load-ci-versions/action.yml`.
- On `citusdata/the-process` `master`, `.github/workflows/test-scripts.yml` runs `.github/scripts/check_release_compat.py` against `versions.json` on every `release-*` branch.

Because both checks block merges, schema changes to `.github/ci-versions.json` or `versions.json` follow three steps:

1. Add support for the new field as optional on `citus` `main` or `the-process` `master`.
2. Add the field to every supported release branch's version file.
3. Make the field required on `main` or `master`.

When validating `versions.json` or running `circleci/images/Makefile` locally on a `the-process` release branch (where `.github/scripts/versions.py` does not exist), fetch `versions.py` from `origin/master` first and pass `VERSIONS_SCRIPT` to `make`:

```bash
git show origin/master:.github/scripts/versions.py > /tmp/versions.py
python3 /tmp/versions.py validate versions.json
make -C circleci/images VERSIONS_SCRIPT=/tmp/versions.py <target>
```

## Normal PostgreSQL minor bump or style checker update

1. For a PostgreSQL minor bump, find every branch in `citusdata/the-process` (`master` and each `release-*` branch) whose `versions.json` lists that PostgreSQL major (see [PostgreSQL minor release checklist](#postgresql-minor-release-checklist)) and open one PR per matching branch. For a style checker update, open a PR against each branch whose `style_checker_tools_version` is changing. Validate each edited file locally (on `master`, run `python3 .github/scripts/versions.py validate versions.json`; on a release branch, fetch `versions.py` from `origin/master` first as shown in [Shared version scripts and compatibility checks](#shared-version-scripts-and-compatibility-checks)).
2. When the PR merges, `build-test-images.yml` builds and pushes the CI images to GitHub Container Registry (`ghcr.io/citusdata/`) with suffix `-v<first 7 chars of the-process SHA>` and sends the `citus-ci-images-ready` repository dispatch event to `citusdata/citus`.
3. In `citusdata/citus`, the version sync workflow `.github/workflows/sync-ci-versions.yml` (backed by `.github/scripts/sync_ci_versions.py`) finds every `citus` branch (`main` and `release-X.Y`) whose `.github/ci-versions.json` sets `the_process_branch` to that line. It verifies every required image exists in `ghcr.io/citusdata/`, refuses to move `the_process_sha` backwards, refuses changes to the set of PostgreSQL majors, and opens or updates one PR on branch `automation/ci-versions-<citus-branch>` updating `.github/ci-versions.json` and the PostgreSQL `pgenv` lines in `.devcontainer/Dockerfile`.
4. Wait for all required checks on each sync PR (primarily `.github/workflows/build_and_test.yml`) to pass and merge it.

For the full cross-repository PostgreSQL minor sequence including `citusdata/docker`, see [PostgreSQL minor release checklist](#postgresql-minor-release-checklist) and [docker.md#updating-postgresql-minor-versions-in-docker](docker.md#updating-postgresql-minor-versions-in-docker).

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

For a release line instead of `master`, use that line's branch name (where `<N>` is the Citus major line number): pass `--ref release-<N>` to `build-test-images.yml`, and keep `--ref main` with `-f line=release-<N>` (plus that branch's `sha` and `tag_suffix`) for `sync-ci-versions.yml`.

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

When cutting a new `release-X.Y` branch from `citus` `main`:

1. Keep `.github/ci-versions.json` (starting with `main`'s `"the_process_branch": "master"`).
2. Switch each CI workflow from `uses: ./.github/actions/load-ci-versions` to `uses: citusdata/citus/.github/actions/load-ci-versions@main`.
3. Remove the branch's copy of `.github/actions/load-ci-versions/`, `.github/scripts/`, and `main`-only workflows or jobs (`sync-ci-versions.yml`, `weekly-release-drift.yml`, the `check-ci-versions-compat` job and its entry in `ci-gate.needs`, and the CI script unit-test step in `build_and_test.yml`).

Two `citus` branches (`main` and `release-X.Y`) can share `the-process` `master` while they support the exact same PostgreSQL majors; `sync-ci-versions.yml` opens a separate sync PR for each branch.

When `main` is ready to add or drop a PostgreSQL major without changing `release-X.Y`:

1. Create branch `release-X` from `master` in `citusdata/the-process`. Keep `versions.json` (updating `"line"` to `"release-X"`) and the image definitions under `circleci/images/`, remove `.github/scripts/` and `master`-only workflows (`reusable-build-test-images.yml`, `test-scripts.yml`, `dependency-security-sync.yml`, and `dependency-security-post-merge.yml`), and replace `.github/workflows/build-test-images.yml` with the release-branch stub copied from an existing `release-*` branch (calling `citusdata/the-process/.github/workflows/reusable-build-test-images.yml@master` with `scripts_ref: master`). Let `build-test-images.yml` publish release images for `release-X`.
2. Open a PR on `citus` `release-X.Y` updating `the_process_branch` to `"release-X"` together with the new `the_process_sha` and `image_suffix`.
3. Update `the-process` `master` for `main`'s new PostgreSQL majors.
