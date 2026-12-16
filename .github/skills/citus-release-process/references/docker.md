# Docker images

This guide covers how `citusdata/docker` updates Dockerfiles after Citus and PostgreSQL releases, how automatic tagging and publishing work, and how to trigger manual builds.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before starting any update or publish workflow or pushing commits, and never move or delete a published git tag).

## The Docker release rule

The Docker release rule lives in the shared policy module `packaging_automation/docker_release_policy.py` in `citusdata/tools` (`decide_docker_release`). Before updating Dockerfiles for a Citus release, it also verifies that the exact Citus Debian package is live in the packagecloud Debian APT index.

The root `Dockerfile` on `citusdata/docker` `master` records the current Citus version in `ARG VERSION` and the Debian package revision in `ENV CITUS_VERSION` (for example `${VERSION}.citus-1`). Compared to the major line of `ARG VERSION`:

- **New minor on the current major** (`X.Y.0`): updates Dockerfiles automatically.
- **Same version with a higher package revision** (for example `citus-2` after `citus-1`): updates Dockerfiles automatically.
- **Patch on the current major** (`X.Y.Z`, `Z > 0`): skipped by default; pass input `force_docker=true` to the Docker update workflow (`update_version.yml`) to include a patch.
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

PostgreSQL minor versions for Docker images live in the `pkgvars` file at the root of `citusdata/docker` (`master`), with entries like `postgres_18_version=18.7`. Docker's default PostgreSQL major is the one in the root `Dockerfile` `FROM postgres:<X.Y>` line in `citusdata/docker` (PostgreSQL 18 today), and `alpine/Dockerfile` uses that same major, so a minor bump of Docker's default PostgreSQL major also needs `postgres:<X.Y>-alpine` on Docker Hub and updates to both default PostgreSQL minor mentions in `README.md` (for the default image and the `alpine` image).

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

When a PostgreSQL-minor-only PR merges to `citusdata/docker` `master`, the push publish workflow `.github/workflows/publish_docker_images_on_push.yml` rebuilds and republishes only the moving Docker Hub tags (`latest`, `alpine`, `postgres_NN`, and `nightly`). Versioned tags (for example `15.0.0`, `15.0.0-alpine`, `15.0.0-pg18`) keep the old PostgreSQL minor until the next Citus release, because the release tagging script `scripts/tag_release.py` in `citusdata/docker` sees no change to `ARG VERSION` or the Debian package revision in the root `Dockerfile` and skips the `publish_tagged_images` job.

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

Every PR and push to `citusdata/docker` `master` runs the render-check workflow `.github/workflows/check_dockerfiles.yml`. It executes `update_docker --exec_path "${GITHUB_WORKSPACE}" --render_only` and fails if any committed Dockerfile differs from the rendered output. Always edit `pkgvars` or the templates and re-render instead of hand-editing generated Dockerfiles.

## Automatic tagging and publishing on merge

Merging a PR to `citusdata/docker` `master` triggers the push publish workflow `.github/workflows/publish_docker_images_on_push.yml`:

1. Builds and pushes the moving Docker Hub tags (`latest`, `alpine`, `postgres_NN`, and `nightly` in its own job).
2. Runs the release tagging script `scripts/tag_release.py` in `citusdata/docker`, which reads `ARG VERSION` and `ENV CITUS_VERSION` from the root `Dockerfile`:
   - Skips prereleases.
   - Creates and pushes annotated git tag `v<VERSION>` if it does not exist yet (never moves an existing tag).
   - Decides whether versioned images need publishing: true when the tag was just created, points to the current commit, or `(ARG VERSION, package_revision)` changed compared to the previous commit (for example a `citus-2` bump).
3. When `scripts/tag_release.py` marks publishing needed, the `publish_tagged_images` job in `publish_docker_images_on_push.yml` calls the reusable tag publish workflow `.github/workflows/publish_docker_images_on_tag.yml` to publish versioned tags (`X`, `X.Y`, `X.Y.Z` and their `-alpine` and `-pgNN` variants, such as `15.1.0-pg18`).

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
