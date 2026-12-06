---
name: release
description: Explain, retry or recover a Pipelines toolkit release, nightly or stable, and build a version's images. Use when the user asks to release Pipelines, bump its toolkit VERSION, move nightly, or build a version's images.
---

# Release the Pipelines Toolkit

Releases are automatic ([ADR 0082](../../../docs/adrs/0082-release-every-passing-push-to-main.md), [ADR 0083](../../../docs/adrs/0083-ship-nightly-on-each-push-and-stable-each-night.md), [engineering-standards.md](../../../engineering-standards.md), "Containers and releases"). Never edit `VERSION` or `examples/sample-client/toolkit.env` by hand, and never open a release pull request: `scripts/ci_docs.py` refuses both.

Scope: the toolkit's releases and their images. Moving a client's pin stays outside this skill.

## How a release happens

1. A change users would notice adds an entry under `## Unreleased` in [CHANGELOG.md](../../../CHANGELOG.md), ending with its upgrade step or "Upgrade step: none." A change of shape starts with "Breaking:" ([ADR 0076](../../../docs/adrs/0076-reserve-major-versions-for-shape-changes.md)); a fix that changes nothing else starts with "Fix:".
2. **Nightly.** When that change reaches `main`, the `check` workflow runs the lanes it needs, side by side. Once they pass, its `nightly` job moves the `nightly` tag and the "Pipelines nightly" [prerelease](https://github.com/ask-dipper/pipelines/releases/tag/nightly) to that commit.
3. **Stable.** Each night at 09:17 UTC, when `## Unreleased` has entries, the workflow runs every lane: each package with every dbt test, the stack, and the upgrade rehearsal. Once all pass, its `release` job runs [release.py](../../../scripts/release.py): "Breaking:" raises the first number, "Fix:" entries only the last, anything else the middle. It commits "Release v<version>", tags it and publishes a [GitHub release](https://github.com/ask-dipper/pipelines/releases).
4. Pull after a stable release, since its commit lands on `main`.

## To release now, or retry

To release what is waiting without waiting for the night, start the check by hand on `main` and watch it:

```sh
gh workflow run check.yml --repo ask-dipper/pipelines --ref main
gh run watch --repo ask-dipper/pipelines "$(gh run list --repo ask-dipper/pipelines -w check.yml -L 1 --json databaseId -q '.[0].databaseId')"
```

When the checks passed but the `release` or `nightly` job failed, re-run only the failed jobs; the checks do not run again:

```sh
gh run rerun <run-id> --failed --repo ask-dipper/pipelines
```

When a tag exists without its GitHub release, the next run on `main` publishes it from the tag.

## Build a version's images

On the machine that runs a client, build the images from the tag. [release.sh](../../../scripts/platform.d/release.sh) refuses to rebuild a numbered version from another commit. Nightly builds again whenever its tag has moved.

```sh
git fetch --tags --force origin
./scripts/platform local release v<version>   # or: ./scripts/platform local release nightly
for component in control-plane ingestion transformations; do
  docker image inspect --format "{{.RepoTags}} {{ index .Config.Labels \"org.opencontainers.image.revision\" }}" "analytics-$component:<version>"
done
```

Report the version, its GitHub release, and the image revisions. To upgrade a client, follow the release's notes, set `TOOLKIT_VERSION` in its `toolkit.env`, and run its `./check`.
