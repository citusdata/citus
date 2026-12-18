# Weekly release drift report

This guide explains every item that can appear in the Monday `Weekly release drift report` issue in `citusdata/citus`, how to fix each one, and the known limits of the check.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before running any workflow with `dry_run=false`, starting any release or publish workflow, or pushing commits or tags; never move or delete a published git tag).

## How the weekly check works

The workflow `.github/workflows/weekly-release-drift.yml` on `citusdata/citus` `main` runs `.github/scripts/check_release_drift.py` every Monday at 08:00 UTC using the built-in `GITHUB_TOKEN` (no GitHub App needed).

It is report-only: it never edits files or opens PRs. When any item is behind or unreadable, it opens or updates one issue titled `Weekly release drift report`. When all checks match, it posts a closing comment and closes the open issue.

To run it manually without touching issues, pass `dry_run=true` (safe read-only run; ask the user before setting `dry_run=false` to edit the live issue):

```bash
gh workflow run weekly-release-drift.yml \
  --repo citusdata/citus \
  --ref main \
  -f dry_run=true
```

## Report items and how to fix them

### CI versions

Each supported `citusdata/citus` branch (`main` and `release-X.Y`) stores its CI versions in `.github/ci-versions.json` (with tracking fields `the_process_branch`, `the_process_sha`, and `image_suffix`), synced from `versions.json` in `citusdata/the-process` via PR branches named `automation/ci-versions-<branch>`.

- **Development image suffix on `<branch>`**: `image_suffix` in `.github/ci-versions.json` uses a `-dev-` preview image suffix instead of a release `-v<7>` suffix. Merge the preview PR in `citusdata/the-process` and sync release images (see [postgres-versions.md](postgres-versions.md)).
- **Image suffix mismatch on `<branch>`**: `image_suffix` does not match `-v<first 7 chars of the_process_sha>`. Re-run the CI sync workflow `sync-ci-versions.yml` or open a PR correcting `.github/ci-versions.json` (see [postgres-versions.md](postgres-versions.md)).
- **the-process commit SHA on `<branch>`**: `the_process_sha` is behind or diverged from the tip of `the_process_branch` on a commit that changed image-affecting files (`versions.json`, `circleci/images/`, `.github/scripts/versions.py`, `.github/scripts/notify_citus.py`, `.github/workflows/build-test-images.yml`, or `.github/workflows/reusable-build-test-images.yml`). Check for an open `automation/ci-versions-<branch>` PR in `citusdata/citus`, or run the image build workflow `build-test-images.yml` in `the-process` and `sync-ci-versions.yml` in `citus` (see [postgres-versions.md](postgres-versions.md)).
- **PostgreSQL versions / Default PostgreSQL major / Style checker version / Upgrade test PostgreSQL majors on `<branch>`**: one or more fields in `.github/ci-versions.json` differ from `versions.json` at the head of `the_process_branch`. Merge the open sync PR, or open a manual PR if the set of PostgreSQL majors changed (see [postgres-versions.md](postgres-versions.md)).

### Devcontainer

- **Devcontainer PostgreSQL versions on `<branch>`**: in `.devcontainer/Dockerfile` on that `citus` branch, the `pgenv` PostgreSQL installer lines (`pgenv build` or `pgenv switch`) do not match `.github/ci-versions.json`. Merge the open sync PR or update `.devcontainer/Dockerfile` in a PR (see [postgres-versions.md](postgres-versions.md)).

### Packages

- **Packagecloud packages for Citus `<X.Y.Z>`**: the newest stable release of a supported Citus major (any major with a `release-X.Y` branch carrying `.github/ci-versions.json`) is missing one or more `postgresql-<pg>-citus-<X.Y>` packages at `<X.Y.Z>.citus-*` in the packagecloud Debian Trixie APT index. Run the release workflow `citus-release.yml` on the `develop` branch of `citusdata/packaging` or check uploads from the package build workflow `build-package.yml` on the `all-citus` branch of `citusdata/packaging` (see [release.md](release.md)).

### PGXN

- **PGXN Citus version**: the public PGXN metadata endpoint `https://api.pgxn.org/dist/citus.json` does not match the newest stable Citus tag. Merge the open PR on the `pgxn-citus` branch of `citusdata/packaging`, or run `citus-release.yml` on `develop` or the PGXN upload workflow `build_package.yml` on `pgxn-citus` in `citusdata/packaging` (see [release.md](release.md)).

### Docker

- **Docker Citus major line**: a newer stable Citus major exists than `ARG VERSION` in the root `Dockerfile` on `citusdata/docker` `master`. Move Docker to the new major with a manual PR using the `update_docker` script's `--prj_ver` mode from `citusdata/tools` (see [docker.md](docker.md)).
- **Docker Citus minor version**: a newer stable `X.Y.0` minor on the current major exists than `ARG VERSION` in `Dockerfile`. Run the Docker update workflow `update_version.yml` on `citusdata/docker` `master` and merge the PR (see [docker.md](docker.md)).
- **Docker Citus package revision**: packagecloud has a higher `.citus-N` revision for the exact Citus version already in `Dockerfile`. Run `update_version.yml` with that `package_revision` (see [docker.md](docker.md)).
- **Docker Hub image tag**: `citusdata/citus:<VERSION>` is missing on Docker Hub. Check the push publish workflow `publish_docker_images_on_push.yml` or run the manual publish workflow `publish_docker_images_on_manual.yml` with `trigger_type=tags` (see [docker.md](docker.md)).
- **Docker git tag**: git tag `v<VERSION>` does not exist in `citusdata/docker`. Check the `tag_release` job in `publish_docker_images_on_push.yml` (see [docker.md](docker.md)).
- **Docker README default PostgreSQL version**: `README.md` in `citusdata/docker` states a different default PostgreSQL minor version than the version file `pkgvars` at the root of `citusdata/docker`. Update `README.md` to match `pkgvars` (see [docker.md](docker.md)).

### Tools

- **setup-tools pin in `citusdata/packaging` or `citusdata/docker`**: the wrapper action `.github/actions/setup-tools/action.yml` pins an older tag than the newest `vX.Y.Z` tag in `citusdata/tools`. Open a pin-bump PR (see [tools.md](tools.md)).

### `the-process` `upgrade_from`

- **upgrade_from tag for PostgreSQL `<pg>` (Citus `<M>.x`) on `<branch>`**: in the `upgrade_from` upgrade-baseline map of `versions.json` on that `citusdata/the-process` branch, the newest entry for Citus major `<M>` is not from `<M>`'s latest minor version (or any entry for `<M>.x` is a prerelease when a stable tag exists). Update `upgrade_from` in `versions.json` (see [postgres-versions.md](postgres-versions.md)).

### Unreadable source (`could not check`, under any category or `General`)

When a GitHub API call, file read, packagecloud APT index, PGXN JSON endpoint, or Docker Hub tag check fails or returns unparseable content, the script records a `could not check` item instead of passing silently. Confirm whether the external service had a temporary outage or a file moved, then re-run `weekly-release-drift.yml`.

## Documented limits

- **Packagecloud coverage**: checks only the Debian Trixie (`debian/trixie`) APT index, not RPM or other Debian/Ubuntu distributions, and only checks Citus majors that have a `release-X.Y` branch carrying `.github/ci-versions.json`.
- **Docker patch releases and rule copy**: patch releases (`Z > 0`) missing from Docker are not flagged as drift. `check_release_drift.py` keeps a small copy of the Docker release rule from `citusdata/tools` (`packaging_automation/docker_release_policy.py`); if only `tools` changes, this check under-reports rather than raising false alarms.
- **Citus `citus_old_version` in `nightly_cassert.yml` and `asan.yml`**: the `citus_old_version` upgrade baseline variable in those two Citus workflows is intentionally not checked because they do not share one version rule across branches.
- **Copied read-only parsers**: `.github/scripts/release_parsers.py` and `.github/scripts/check_release_drift.py` keep small copies of parsing rules from `tools`, `packaging`, and `the-process` (Dockerfile `ARG VERSION` and package revision, Citus tag parsing, `pkgvars` reading, APT index parsing, and the `the-process` image path filter). Each copy names its owning file in a comment.
