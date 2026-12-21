# Docker images

This guide covers how `citusdata/docker` updates Dockerfiles after Citus and PostgreSQL releases, how automatic tagging and publishing work, how to trigger manual builds, and how to roll back a bad release.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before starting any update or publish workflow or pushing commits, and never move or delete a published git tag).

## The Docker release rule

The Docker release rule lives in the shared policy module `packaging_automation/docker_release_policy.py` in `citusdata/tools` (`decide_docker_release`). Before updating Dockerfiles for a Citus release, it also verifies that the exact Citus Debian package is live in the packagecloud Debian APT index.

The root `Dockerfile` on `citusdata/docker` `master` records the current Citus version in `ARG VERSION` and the Debian package revision in `ENV CITUS_VERSION` (for example `${VERSION}.citus-1`). Compared to the major line of `ARG VERSION`:

- **New minor on the current major** (`X.Y.0`): updates Dockerfiles automatically.
- **Same version with a higher package revision** (for example `citus-2` after `citus-1`): updates Dockerfiles automatically (the same version and revision is skipped).
- **Newer patch on the current major** (`X.Y.Z`, `Z > 0`): skipped by default; pass input `force_docker=true` to the Docker update workflow (`update_version.yml`) to include a patch.
- **Older version or lower package revision on the current major**: fails on purpose (moving Docker backwards is rejected).
- **Older major or prerelease** (`beta` / `rc`): skipped by default, and rejected if `force_docker=true` is set.
- **Newer Citus major** (for example `16.0.0` while `Dockerfile` is on `15.x`): fails on purpose; move Docker to the new major with a manual PR first.

## Updating Docker for a Citus release or forcing a patch

Merging a release PR to the `all-citus` branch of `citusdata/packaging` automatically dispatches the Docker update workflow `.github/workflows/update_version.yml` (shown as `Update Version on Docker Files`) on `citusdata/docker` `master` with `force_docker=false` (see [release.md](release.md)). That workflow runs the `update_docker` script from `citusdata/tools` and opens or updates a PR on branch `release/docker-<source_tag>` when files change.

To run it manually, or to force a patch release on Docker's current Citus major onto Docker, ask the user and run (replace `vX.Y.Z` with the target Citus release tag):

```bash
gh workflow run update_version.yml \
  --repo citusdata/docker \
  --ref master \
  -f source_tag=vX.Y.Z \
  -f package_revision=1 \
  -f force_docker=true \
  -f changelog_name="Your Name" \
  -f changelog_email="you@example.com"
```

Required input: `source_tag`. Optional inputs: `package_revision` (defaults to `1`), `force_docker` (defaults to `false`; set `true` to force a patch release on Docker's current Citus major), `changelog_name`, and `changelog_email` (both default to the user who started the run).

## Updating PostgreSQL minor versions in Docker

PostgreSQL minor versions for Docker images live in the `pkgvars` file at the root of `citusdata/docker` (`master`), with entries like `postgres_18_version=18.7`. Docker's default PostgreSQL major is the one in the root `Dockerfile` `FROM postgres:<X.Y>` line in `citusdata/docker`, and `alpine/Dockerfile` uses that same major, so a minor bump of Docker's default PostgreSQL major also needs `postgres:<X.Y>-alpine` on Docker Hub and updates to both default PostgreSQL minor mentions in `README.md` (for the default image and the `alpine` image).

Complete the `citusdata/the-process` and `citusdata/citus` sync steps first so all required checks on each Citus sync PR (primarily the Citus build and test workflow `.github/workflows/build_and_test.yml`) pass before updating Docker (see [postgres-versions.md#postgresql-minor-release-checklist](postgres-versions.md#postgresql-minor-release-checklist)).

1. Confirm that the official `postgres:<X.Y>` image exists on Docker Hub before bumping (where `<X.Y>` is the new PostgreSQL major.minor version), plus `postgres:<X.Y>-alpine` for a minor bump of Docker's default PostgreSQL major, otherwise the Docker build fails:

   ```bash
   docker manifest inspect postgres:<X.Y> >/dev/null
   docker manifest inspect postgres:<X.Y>-alpine >/dev/null
   ```

2. On a branch of `citusdata/docker`, update the PostgreSQL minor version(s) in `pkgvars`, and for a minor bump of Docker's default PostgreSQL major also update both default PostgreSQL minor mentions in `README.md`.
3. Re-render all generated Dockerfiles (`Dockerfile`, `alpine/Dockerfile`, each `postgres-<major>/Dockerfile`, and `docker-compose.yml`) from templates using `packaging_automation/update_docker.py` from `citusdata/tools`. Use the exact `citusdata/tools` tag pinned in `citusdata/docker`'s wrapper action `.github/actions/setup-tools/action.yml` (the CI render check `.github/workflows/check_dockerfiles.yml` uses that pin, so a different `citusdata/tools` version can render differently). Clone `citusdata/tools` at that tag into a folder named `tools`, install its Python dependencies from `tools/packaging_automation/requirements.txt` into a temporary virtual environment (on Linux, installing `pycurl` needs `libcurl4-openssl-dev` and `libssl-dev`, as installed by `citusdata/tools` `.github/actions/setup-tools/action.yml`), and set `PYTHONPATH` to the parent folder of `tools`:

   ```bash
   git clone --branch <pinned-tag> --depth 1 \
     https://github.com/citusdata/tools.git /tmp/citus-tools/tools
   python3 -m venv /tmp/citus-tools/venv
   /tmp/citus-tools/venv/bin/python -m pip install \
     -r /tmp/citus-tools/tools/packaging_automation/requirements.txt
   PYTHONPATH=/tmp/citus-tools /tmp/citus-tools/venv/bin/python \
     -m tools.packaging_automation.update_docker \
     --exec_path /path/to/docker \
     --render_only
   ```

   `--render_only` updates the generated Dockerfiles without editing `CHANGELOG.md`. Past `citusdata/docker` `CHANGELOG.md` entries record PostgreSQL minor bumps inside the next Citus release entry rather than adding a standalone changelog entry.

4. Review the diff and open a PR against `citusdata/docker` `master`.

When a PostgreSQL-minor-only PR merges to `citusdata/docker` `master`, the push publish workflow `.github/workflows/publish_docker_images_on_push.yml` rebuilds and republishes only the moving Docker Hub tags (`latest`, `alpine`, `postgres_NN`, and `nightly`). Existing versioned tags (for example `15.0.0`, `15.0.0-alpine`, `15.0.0-pg18`) keep the PostgreSQL minor they were released with (the next Citus release publishes its own versioned tags with the updated minor, and only a new package revision of the current release republishes its existing versioned tags), because the release tagging script `scripts/tag_release.py` in `citusdata/docker` compares Docker Hub's versioned tags only against the Citus version and package revision in the Dockerfiles, sees they already match, and skips the `publish_tagged_images` job.

## Moving Docker to a new Citus major

After packages for the new Citus major (`X.0.0`) are published on packagecloud (see [release.md](release.md)):

1. On a branch of `citusdata/docker`, update `pkgvars` and `README.md` first if supported PostgreSQL majors also changed (along with the default `FROM postgres:<major>` in root `Dockerfile`, workflow matrices, and any added or removed `postgres-<major>/` directories).
2. Run `update_docker` with `--prj_ver` (direct write mode for moving to the new Citus major `X.0.0`; add `--package-revision <N>` if the revision is not `1`):

```bash
python -m tools.packaging_automation.update_docker \
  --exec_path /path/to/docker \
  --prj_ver X.0.0
```

(If you adjust `pkgvars` later, re-run with `--render_only` so the render check passes.)

3. Review the rendered Dockerfiles and `CHANGELOG.md`, then open a manual PR against `citusdata/docker` `master`.

## Dockerfile render check

Every PR and push to `citusdata/docker` `master` runs the render-check workflow `.github/workflows/check_dockerfiles.yml`. It executes `update_docker --exec_path "${GITHUB_WORKSPACE}" --render_only` and fails if any committed Dockerfile differs from the rendered output. Always edit `pkgvars` or the templates and re-render instead of hand-editing generated Dockerfiles. On pull requests, the same workflow also runs the rollback check script `scripts/warn_version_rollback.py` in `citusdata/docker`, which prints a non-blocking warning if the PR moves the Citus version, package revision, or any PostgreSQL minor version backwards.

## Automatic tagging and publishing on merge

Docker Hub follows the newest commit on `citusdata/docker` `master`. Every branch-based publish checks the live tip of `origin/master` before building or pushing, including the push publish workflow `.github/workflows/publish_docker_images_on_push.yml`, its reusable tag publish workflow `.github/workflows/publish_docker_images_on_tag.yml`, the daily scheduled publish workflow `.github/workflows/publish_docker_images_cron.yml`, and manual `main` and `nightly` runs of the manual publish workflow `.github/workflows/publish_docker_images_on_manual.yml`. A run for an older commit (for example a re-run of an earlier workflow run) prints a warning and stops without building or pushing.

Merging a PR to `citusdata/docker` `master` triggers `.github/workflows/publish_docker_images_on_push.yml`:

1. Builds and pushes the moving Docker Hub tags (`latest`, `alpine`, `postgres_NN`, and `nightly` in its own job).
2. Runs the release tagging script `scripts/tag_release.py` in `citusdata/docker`, which reads `ARG VERSION` and `ENV CITUS_VERSION` from the root `Dockerfile`:
   - Checks that the commit is still the live tip of `origin/master` and skips prereleases.
   - Calls the versioned tag check in the Docker publish script `packaging_automation/publish_docker.py` (in `citusdata/tools`) to inspect Docker Hub's `X`, `X.Y`, and `X.Y.Z` tags across every regular image type (`latest`, `alpine`, and each `postgres_NN`), comparing them against the Citus version and package revision in each image's Dockerfile (Alpine images have no package revision).
   - Creates and pushes annotated git tag `vX.Y.Z` if it does not exist yet (never moves an existing tag).
   - Marks versioned images as needing publish whenever any `X`, `X.Y`, or `X.Y.Z` tag on Docker Hub is missing or does not match the Dockerfile's Citus version and package revision. Because this compares against Docker Hub instead of the previous commit, a package-revision or release run cancelled in the queue is published by the next run on `master`.
3. When `scripts/tag_release.py` marks publishing needed, the `publish_tagged_images` job in `publish_docker_images_on_push.yml` calls `.github/workflows/publish_docker_images_on_tag.yml` at the current commit to publish the versioned tags (`X`, `X.Y`, `X.Y.Z` and their `-alpine` and `-pgNN` variants, such as `15.1.0-pg18`).

If Docker Hub cannot be read during the check (for example due to a rate limit or login problem), the publish stops with an error; re-run the workflow after the problem clears.

## Manual Docker image publish

To republish Docker Hub images on demand, use `.github/workflows/publish_docker_images_on_manual.yml` (shown as `On Demand (Manual) Docker Image Build`) on `citusdata/docker` `master`. Ask the user before running:

```bash
# Republish moving tags (latest, alpine, postgres_NN) from master
gh workflow run publish_docker_images_on_manual.yml \
  --repo citusdata/docker \
  --ref master \
  -f trigger_type=main

# Republish versioned tags for an existing stable git tag on master
gh workflow run publish_docker_images_on_manual.yml \
  --repo citusdata/docker \
  --ref master \
  -f trigger_type=tags \
  -f tag_name=vX.Y.Z

# Republish the nightly image
gh workflow run publish_docker_images_on_manual.yml \
  --repo citusdata/docker \
  --ref master \
  -f trigger_type=nightly
```

`trigger_type` is required (`main`, `tags`, or `nightly`). `tag_name` is required when `trigger_type=tags` (must be a stable tag like `vX.Y.Z`) and must be omitted for `main` and `nightly`.

- **`main` and `nightly` runs** check the live tip of `origin/master` first and stop without building or pushing if the checked-out commit is older than the live tip.
- **`tags` runs and hand-pushed git tags** (`.github/workflows/publish_docker_images_on_tag.yml`) write `X`, `X.Y`, and `X.Y.Z` only when the tag's commit is the live tip of `origin/master`. For any release that is not `master`'s current commit, the workflow writes only that release's exact `X.Y.Z` images (and `-alpine` and `-pgNN` variants) and refuses if Docker Hub already holds a newer Citus version or package revision there; the shared `X`, `X.Y`, and moving tags stay under `master`'s control.
- If Docker Hub cannot be read (for example due to a rate limit or login problem), the publish stops with an error; re-run it after the problem clears.

## Rolling back a bad Docker release

There is no override flag to publish an older commit directly. To roll back Docker Hub to an older release, move `citusdata/docker` `master` back through a normal PR:

1. Open a reviewed PR against `citusdata/docker` `master` that puts the older version back: revert the release or package-revision commit, or set the older PostgreSQL minor version in `pkgvars` (plus both default PostgreSQL minor mentions in `README.md` if reverting a minor bump of Docker's default PostgreSQL major) and re-render the Dockerfiles with `update_docker --render_only`.
2. Expect the non-blocking rollback warning on that PR: `.github/workflows/check_dockerfiles.yml` runs `scripts/warn_version_rollback.py` and warns that the PR moves a version backwards, without failing the check.
3. Merge the PR to `master`. `.github/workflows/publish_docker_images_on_push.yml` publishes the older release to the moving tags (`latest`, `alpine`, `postgres_NN`, and `nightly`) and, when the Citus version or package revision differs from Docker Hub, republishes `X`, `X.Y`, and `X.Y.Z` (and their `-alpine` and `-pgNN` variants) to match `master`.

Notes:

- **PostgreSQL minor versions and versioned tags**: versioned tags keep the PostgreSQL minor they were released with; a PostgreSQL minor bump or revert in `pkgvars` with no Citus change updates only the moving tags (`latest`, `alpine`, `postgres_NN`). If a Citus release shipped with a bad PostgreSQL minor, reverting `pkgvars` fixes the moving tags, while that release's versioned tags keep the bad minor until a new package revision of that release republishes them.
- **Older commits before this publishing rule**: do not hand-push new `v*` git tags onto `citusdata/docker` commits from before this change, because GitHub runs the tagged commit's own older `.github/workflows/publish_docker_images_on_tag.yml` workflow without the tip-of-`master` checks.
- **Alpine narrow known case**: a manual `tags` publish from an old tag commit can overwrite an Alpine-only fix at the same Citus version, because Alpine images build from source and have no package revision for the Docker Hub comparison.
