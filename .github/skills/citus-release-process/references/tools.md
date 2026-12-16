# Releasing and pinning `citusdata/tools`

This guide covers changing the shared release scripts in `citusdata/tools`, tagging a new release, and updating the pins in `citusdata/packaging` and `citusdata/docker`.

Agents: follow the rules in [SKILL.md](../SKILL.md) (ask the user before tagging or pushing, and never move or delete a published git tag).

## What `citusdata/tools` owns

`citusdata/tools` (default branch `develop`) holds the shared Python release automation under `packaging_automation/` (including `docker_release_policy.py`, `update_docker.py`, `publish_docker.py`, and package preparation scripts; see [packaging_automation/README.md](https://github.com/citusdata/tools/blob/develop/packaging_automation/README.md) for CLI options) and the shared GitHub Action `.github/actions/setup-tools/action.yml`, which installs Python and exposes `tools` on `PYTHONPATH` for workflows in `citusdata/packaging` and `citusdata/docker`.

## Step 1: Merge changes and tag the next version

1. Open and merge your PR into `citusdata/tools` `develop`.
2. Find the newest semantic release tag `vX.Y.Z` (ignore non-release test tags such as `vtest`):

```bash
git fetch origin --tags
git tag --list 'v*.*.*' --sort=-v:refname | head -n 5
```

3. Ask the user for confirmation, then create and push an annotated tag on `develop` for the next version. Replace `vX.Y.Z` with the next version after the newest tag found in step 2 (normally the next patch). Never move or delete an existing tag; if a fix is needed after tagging, merge the fix and tag the next patch version.

```bash
git tag -a vX.Y.Z -m "Release vX.Y.Z"
git push origin vX.Y.Z
```

## Step 2: Update the one-line pin in `packaging` and `docker`

Both repositories pin `setup-tools` in a single wrapper action file:

- `citusdata/packaging` (`develop` branch): `.github/actions/setup-tools/action.yml`
- `citusdata/docker` (`master` branch): `.github/actions/setup-tools/action.yml`

Each file has one `uses:` line pointing at `citusdata/tools/.github/actions/setup-tools@vX.Y.Z`. Open one PR in each repository updating only that tag to the new `vX.Y.Z` and merge it after checks pass. Until both pins match the newest `vX.Y.Z` tag, the Monday drift check reports the older pin (see [drift-report.md](drift-report.md)).
