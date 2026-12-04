---
name: release
description: Cut a numbered Pipelines toolkit release PR, merge it to main with a merge commit, and build the versioned toolkit images. Use when the user asks to release Pipelines or bump its toolkit VERSION.
---

# Release the Pipelines Toolkit

Follow [engineering-standards.md](../../../engineering-standards.md) ("Containers and releases"), [ADR 0036](../../../docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md), [ADR 0042](../../../docs/adrs/0042-ship-a-contract-with-each-release.md), and [release.sh](../../../scripts/platform.d/release.sh).

Scope: only cut and build the Pipelines toolkit release here. Client repository upgrades and Dipper coordination stay outside this skill.

## 1. Pre-flight and version selection

1. Fetch `origin/main` and confirm the working tree is clean before branching:
   ```sh
   git fetch origin main && git status --short
   ```
2. Read [CHANGELOG.md](../../../CHANGELOG.md) under `## Unreleased`. Confirm the section is non-empty and that every user-visible entry states its upgrade step (or says none is needed), and that any breaking contract change starts with `Breaking:`.
3. Inspect what changed since the last release commit (`git log -n 1 --format=%H -- VERSION`):
   - Check the current `VERSION` in [VERSION](../../../VERSION) (`MAJOR.MINOR.PATCH`).
   - Compare [contract.json](../../../contract.json) against that last release commit (`git diff <last-release-sha> origin/main -- contract.json`).
   - Pick the next version:
     - **Major** (`(MAJOR + 1).0.0`) when `contract.json` removed, renamed or retyped an entry, or made an optional setting required, or any entry under `## Unreleased` starts with `Breaking:` (ADR 0076). A changed tuning value, such as `days_per_run`, is not a major change.
     - **Minor** (`MAJOR.(MINOR + 1).0`) otherwise.
4. Confirm the target `<version>` with the user unless they already named it.

## 2. Create the 3-file release PR

1. Branch cleanly off `origin/main` without tracking `origin/main`:
   ```sh
   git checkout --no-track -b release-<version> origin/main
   ```
2. Edit **only** these three files:
   - [VERSION](../../../VERSION): set to `<version>` (`MAJOR.MINOR.PATCH`).
   - [CHANGELOG.md](../../../CHANGELOG.md): rename `## Unreleased` to `## <version>` and add an empty `## Unreleased` section above it.
   - [examples/sample-client/toolkit.env](../../../examples/sample-client/toolkit.env): set `TOOLKIT_VERSION=<version>`.
3. Verify the release files and guards locally:
   ```sh
   git diff --check && sh scripts/check-versions.sh && python3 scripts/contract.py && python3 scripts/ci_docs.py origin/main && sh scripts/test-release.sh
   ```
   Confirm `git status --short` lists only `CHANGELOG.md`, `VERSION`, and `examples/sample-client/toolkit.env`.
   Then rehearse the upgrade from the previous release ([ADR 0075](../../../docs/adrs/0075-rehearse-raw-upgrades.md)); stop if it fails:
   ```sh
   ./scripts/platform local upgrade
   ```
4. Commit with subject `Release toolkit <version>`, push the branch explicitly, and open a PR against `main` titled `Release toolkit <version>`:
   ```sh
   git add -- CHANGELOG.md VERSION examples/sample-client/toolkit.env
   git commit -m "Release toolkit <version>"
   git push -u origin HEAD:refs/heads/release-<version>
   ```
5. A pushed branch does not start CI. Start the full check on the release branch, then wait for `Check / pick-runner` and `Check / check` to finish and pass on the PR's head SHA:
   ```sh
   gh workflow run check.yml --repo ask-dipper/pipelines --ref release-<version>
   ```

> **Never** run `./scripts/platform local release` before the release PR is merged. `release.sh` stamps each image with `org.opencontainers.image.revision` and refuses to rebuild the same `<version>` from a different commit.

## 3. Merge and build immutable release images

1. Merge the PR using a **merge commit** (never squash or rebase) so the released commit stays in `main` history:
   ```sh
   gh pr merge <pr-url> --repo ask-dipper/pipelines --merge --match-head-commit <head-sha>
   ```
2. Record `<merge-sha>` from `gh pr view <pr-url> --repo ask-dipper/pipelines --json state,mergeCommit` (`state == "MERGED"`), fetch `origin/main`, and verify `origin/main` points at `<merge-sha>`:
   ```sh
   git fetch origin main
   test "$(git rev-parse origin/main)" = "<merge-sha>"
   ./scripts/platform local release "<merge-sha>"
   ```
3. Verify all three toolkit images exist and carry the exact merge commit revision label:
   ```sh
   for component in control-plane ingestion transformations; do
     docker image inspect --format "{{.RepoTags}} {{ index .Config.Labels \"org.opencontainers.image.revision\" }}" "analytics-$component:<version>"
   done
   ```
4. Report the PR URL, merge commit SHA, built image IDs, and remind the operator to fast-forward any local `main` checkout used for `contract.json` and upgrade pinned client repositories one at a time per [CHANGELOG.md](../../../CHANGELOG.md).
