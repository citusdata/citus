# Releasing Citus

This guide covers building and publishing Citus OS packages to packagecloud, publishing source archives to PGXN, and handing off to Docker.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before starting any release or publish workflow, and never move or delete a published git tag).

## Before starting

1. Confirm that the release git tag already exists on `citusdata/citus`. Stable tags use `vX.Y.Z` (for example `v15.1.0`). Prerelease tags use an underscore, never a hyphen (for example `v15.1.0_beta1`).
2. For a new Citus major (for example `v16.0.0`), confirm that the PostgreSQL compatibility file `postgres-matrix.yml` on the `all-citus` branch of `citusdata/packaging` lists the supported PostgreSQL majors for that Citus version. The release workflow (`citus-release.yml`) reads that file and stops if no supported PostgreSQL majors match.

## Behavior by release type

In `citusdata/packaging`, the `all-citus` branch builds OS packages for packagecloud and the `pgxn-citus` branch publishes source archives to PGXN.

| Release type | Example tag | `all-citus` PR | `pgxn-citus` PR | Docker after `all-citus` merge |
|---|---|---|---|---|
| New minor on current line | `v15.1.0` | Opened | Opened | Opens PR automatically |
| Patch on current line | `v15.1.1` | Opened | Opened | Skipped by default; force if needed (see [docker.md](docker.md)) |
| Release on older line | `v14.2.1` | Opened | Skipped (PGXN only moves forward) | Skipped |
| Beta / prerelease | `v15.1.0_beta1` | Opened | Skipped | Skipped |
| New package revision | `v15.1.0` (package revision `2`) | Opened | Skipped (no revision on PGXN) | Opens PR automatically for a higher revision of Docker's current version or a new minor (`X.Y.0`) on Docker's current major; see rule below |
| New Citus major | `v16.0.0` | Opened | Opened | Fails on purpose; requires a manual Docker PR (see [docker.md](docker.md)) |

Docker follows `decide_docker_release` in `citusdata/tools` (`packaging_automation/docker_release_policy.py`): it updates automatically for a higher package revision of the same version Docker ships and for a new minor (`X.Y.0`) on Docker's current major; newer patch releases need `force_docker=true`; older majors and prereleases are skipped; an older version or lower package revision on Docker's current major fails (moving backwards is rejected); a newer major fails until Docker is moved by hand (see [docker.md#the-docker-release-rule](docker.md#the-docker-release-rule)).

## Step 1: Run the release workflow

The release workflow `.github/workflows/citus-release.yml` (shown as `Citus Release`) lives on the `develop` branch of `citusdata/packaging`. It reads the target tag and `pkgvars` version files on the `all-citus` and `pgxn-citus` branches, opens or updates the needed PRs, and creates or updates one tracking issue.

Ask the user before running (replace `vX.Y.Z` with the Citus release tag on `citusdata/citus`, such as a stable tag or a prerelease tag using an underscore before `beta` or `rc`):

```bash
gh workflow run citus-release.yml \
  --repo citusdata/packaging \
  --ref develop \
  -f citus_tag=vX.Y.Z \
  -f package_revision=1 \
  -f changelog_name="Your Name" \
  -f changelog_email="you@example.com" \
  -f changelog_entry="Optional changelog note"
```

Required inputs: `citus_tag`, `changelog_name`, and `changelog_email`. Optional inputs: `package_revision` (whole number `1` through `9`, defaults to `1`) and `changelog_entry` (defaults to empty).

## The `Release <tag>` tracking issue

`citus-release.yml` creates or updates one issue titled `Release <citus_tag>` (labeled `release_checklist`) in `citusdata/packaging`. The issue tracks OS packages, Docker, PGXN, and the manual PGDG RPM Redmine request, and links to the opened PRs:

- `release/citus-<citus_tag>` targeting `all-citus` (OS packages)
- `release/pgxn-<citus_tag>` targeting `pgxn-citus` (PGXN archive, opened only for stable releases strictly newer than the `pkglatest` version entry in `pgxn-citus`'s `pkgvars` file)

Re-running `citus-release.yml` for the same tag updates the open PRs and the same tracking issue instead of opening duplicates. If `all-citus` already has the exact `<version>.citus-<revision>` in its `pkgvars` `pkglatest` entry, the workflow skips opening an `all-citus` PR.

## Step 2: Review and merge the PRs

### Merging the `all-citus` PR

Merging the `all-citus` PR triggers the package build workflow `.github/workflows/build-package.yml` on `all-citus` (which calls the shared build workflow `.github/workflows/reusable-build-package.yml` on `develop`). That workflow runs these steps automatically:

1. Builds packages for Debian (`bookworm`, `trixie`), Ubuntu (`jammy`, `noble`, `resolute`), Enterprise Linux (`el/8`, `el/9`), and Oracle Linux (`ol/8`, `ol/9`) on `amd64` (plus `arm64` for Debian and Ubuntu when the `citusdata/packaging` repository variable `DEB_BUILD_MULTI_ARCH` is set to `true`).
2. Installs and tests the built packages in clean containers.
3. Uploads all packages to the `citusdata/community` repository on packagecloud, skipping files that already exist.
4. Runs the live package installation test workflow `.github/workflows/test-package-installation.yml` on `develop` in smoke-test mode (`smoke_only=true`).
5. Triggers the Docker update workflow `.github/workflows/update_version.yml` on `citusdata/docker` (`master`) with `force_docker=false` so patch releases are skipped by default (see [docker.md](docker.md)).

### Merging the `pgxn-citus` PR

When a `pgxn-citus` PR is opened, merging it triggers the PGXN release workflow `.github/workflows/build_package.yml` (shown as `Release on PGXN`) on the `pgxn-citus` branch. On PR branches it only checks the bundle; on `pgxn-citus` it builds `citus-<version>.zip` and uploads it to PGXN.

## Step 3: Verify the release

1. Confirm that `build-package.yml` on `citusdata/packaging` (`all-citus`) passed every job, including packagecloud upload and the post-upload `test-package-installation.yml` smoke check.
2. To run a full live installation check across supported OS targets from packagecloud, run `.github/workflows/test-package-installation.yml` on `citusdata/packaging` (`develop`), replacing `X.Y.Z` with the Citus version and `N` with the package revision:

```bash
gh workflow run test-package-installation.yml \
  --repo citusdata/packaging \
  --ref develop \
  -f citus_version=X.Y.Z.citus-N \
  -f channel=community
```

For a beta release, pass the beta package version itself using an underscore before `beta` (for example `-f citus_version=X.Y.Z_betaN.citus-N`, where the first `N` is the beta number and the second `N` is the package revision); beta package naming is inferred automatically from `citus_version` (`rpm_beta=true` is only for `community-nightlies` runs).

3. If a `pgxn-citus` PR was merged, confirm `build_package.yml` succeeded on `pgxn-citus` and that the public PGXN metadata endpoint `https://api.pgxn.org/dist/citus.json` returns the new version.
4. If the release updates Docker, review and merge the `docker` PR and check Docker Hub (see [docker.md](docker.md)).

## Re-running after a failure

### Transient build, upload, or network failure

When no packaging files need to change, re-run the failed job in GitHub Actions or trigger the branch workflow again (ask the user first):

```bash
# Re-run OS package builds, upload (already uploaded files are skipped), and smoke test
gh workflow run build-package.yml \
  --repo citusdata/packaging \
  --ref all-citus

# Re-run PGXN upload
gh workflow run build_package.yml \
  --repo citusdata/packaging \
  --ref pgxn-citus
```

### Packaging content fix after packages were uploaded

Packagecloud does not overwrite an already-uploaded package version such as `15.1.0.citus-1`. A packaging content fix therefore requires a new package revision:

1. Merge the packaging fix onto `all-citus` (or `develop` if it is a workflow or script change).
2. Re-run `citus-release.yml` with the same `citus_tag` and the next `package_revision` (for example `2`).
3. Merge the new `all-citus` PR. Never delete or move the `citusdata/citus` git tag.
