---
name: citus-release-process
description: Operate the Citus release lifecycle across citus, the-process, packaging, docker, and tools. Covers releasing Citus packages and PGXN archives, bumping PostgreSQL and CI image versions, handling CI version sync PRs and weekly security syncs, updating and publishing Docker images, releasing tools pins, and resolving the weekly release drift issue. USE WHEN asked to release Citus (new minor, patch, beta, package revision, or new major), bump PostgreSQL versions or CI images, handle a CI version sync PR or dependency security sync, update, publish, or roll back Citus Docker images, bump citusdata/tools and its pins, or investigate and fix the Weekly release drift report issue. DO NOT USE for backporting Citus C or SQL changes to release branches (use citus-backport), fixing check-style formatting (use citus-check-style-reindent), or merging a batch of ordinary PRs (use citus-merge-loop).
---

# Citus release process

This skill covers releasing Citus, updating PostgreSQL and CI image versions, maintaining Docker images, pinning shared release tools, and fixing items from the weekly drift report.

## Rules for agents

1. Ask the user for confirmation before starting any release, build, or publish workflow, pushing commits, or pushing git tags.
2. Never move or delete a published git tag in any repository. For a packaging fix after upload, use the next package revision (see [references/release.md](references/release.md)). For a tools fix after tagging, tag the next version (see [references/tools.md](references/tools.md)).
3. Open only the reference files below that apply to the user's task (follow links between references when a task spans repositories, such as a PostgreSQL minor release).

## Repositories involved

Five GitHub repositories participate in the release lifecycle:

| Repository | Role |
|---|---|
| `citusdata/citus` | Citus source code, release tags (`vX.Y.Z`), CI version config, sync workflow, and the Monday drift check |
| `citusdata/the-process` | Source of truth for CI PostgreSQL versions, upgrade test baselines, and CI container images |
| `citusdata/packaging` | Builds and publishes Debian, Ubuntu, Enterprise Linux, and Oracle Linux packages to packagecloud, and source archives to PGXN |
| `citusdata/docker` | Builds and publishes official `citusdata/citus` Docker images to Docker Hub |
| `citusdata/tools` | Shared Python release scripts and the `setup-tools` GitHub Action used by `packaging` and `docker` |

## Reference map

| Task | Reference |
|---|---|
| PostgreSQL minor release (for example `18.8`) across all repositories | [references/postgres-versions.md#postgresql-minor-release-checklist](references/postgres-versions.md#postgresql-minor-release-checklist) |
| Release Citus (new minor, patch, older line, beta, package revision, or new major), check the tracking issue, verify uploads, or recover after a failure | [references/release.md](references/release.md) |
| Bump PostgreSQL or style checker versions in `the-process`, work on Citus CI sync PRs, run the weekly security sync, add or remove a PostgreSQL major, or split a release line | [references/postgres-versions.md](references/postgres-versions.md) |
| Follow the Docker release rule, force a patch onto Docker, update Docker PostgreSQL minors, move Docker to a new Citus major, run manual Docker image builds, or roll back a bad Docker release | [references/docker.md](references/docker.md) |
| Change `citusdata/tools`, tag the next release, and update the `setup-tools` pin in `packaging` and `docker` | [references/tools.md](references/tools.md) |
| Understand and fix every item in the Monday `Weekly release drift report` issue, including unreadable sources and check limits | [references/drift-report.md](references/drift-report.md) |
