---
name: release
description: Explain, retry or recover a Pipelines toolkit release, and build a released version's images. Use when the user asks to release Pipelines, bump its toolkit VERSION, or build a version's images.
---

# Release the Pipelines Toolkit

Releases are automatic ([ADR 0082](../../../docs/adrs/0082-release-every-passing-push-to-main.md), [engineering-standards.md](../../../engineering-standards.md), "Containers and releases"). Never edit `VERSION` or `examples/sample-client/toolkit.env` by hand, and never open a release pull request: `scripts/ci_docs.py` refuses both.

Scope: the toolkit release and its images. Moving a client's pin stays outside this skill.

## How a release happens

1. A change users would notice adds an entry under `## Unreleased` in [CHANGELOG.md](../../../CHANGELOG.md), ending with its upgrade step or "Upgrade step: none." A change of shape starts with "Breaking:" ([ADR 0076](../../../docs/adrs/0076-reserve-major-versions-for-shape-changes.md)); a fix that changes nothing else starts with "Fix:".
2. When that change reaches `main`, the `check` workflow runs every check, every dbt test and the upgrade rehearsal. Once they pass, its `release` job runs [release.py](../../../scripts/release.py): "Breaking:" raises the first number, "Fix:" entries only the last, anything else the middle. It commits "Release v<version>", tags it and publishes a [GitHub release](https://github.com/ask-dipper/pipelines/releases).
3. Pull before the next push to `main`, since the release commit lands after yours.

## To release what is waiting

When `## Unreleased` on `main` has entries but no release came, as after a failed or skipped run, start the check by hand on `main` and watch it:

```sh
gh workflow run check.yml --repo ask-dipper/pipelines --ref main
gh run watch --repo ask-dipper/pipelines "$(gh run list --repo ask-dipper/pipelines -w check.yml -L 1 --json databaseId -q '.[0].databaseId')"
```

When a tag exists without its GitHub release, the same run publishes it from the tag.

## Build a version's images

On the machine that runs a client, build the images from the tag. [release.sh](../../../scripts/platform.d/release.sh) refuses to rebuild a version from another commit.

```sh
git fetch --tags origin
./scripts/platform local release v<version>
for component in control-plane ingestion transformations; do
  docker image inspect --format "{{.RepoTags}} {{ index .Config.Labels \"org.opencontainers.image.revision\" }}" "analytics-$component:<version>"
done
```

Report the version, its GitHub release, and the image revisions. To upgrade a client, follow the release's notes, set `TOOLKIT_VERSION` in its `toolkit.env`, and run its `./check`.
