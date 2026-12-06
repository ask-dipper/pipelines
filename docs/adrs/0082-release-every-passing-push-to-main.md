# 0082: Release every passing push to main

Date: 2026-12-06

## Status

Accepted by the owner on 2026-12-06. Amends
[0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md),
which it gives a release flow, and
[0076](0076-reserve-major-versions-for-shape-changes.md), whose
"everything else is a minor version" now leaves fixes to the last number.
Amended by [0083](0083-ship-nightly-on-each-push-and-stable-each-night.md):
a push now moves the nightly channel, and the numbered release runs each
night or by hand. Images stay built on each machine:
[0005](0005-promote-immutable-release-images.md)'s registry is still unbuilt.

## Context

A release was a pull request by hand: set `VERSION`, rename
`## Unreleased`, merge it with a merge commit, then build the images. Changes
waited in `## Unreleased` until someone cut one, so a client could not pin a
fix without that extra step, and nothing marked a release in Git or on
GitHub. Dipper releases each passing push to main, as Lightdash and other
tools that ship from main do, and pins both products the same way.

## Decision

- **A passing push to main is a release when `## Unreleased` has entries.**
  The `check` workflow then runs every check, every dbt test and the upgrade
  rehearsal from the last release
  ([0075](0075-rehearse-raw-upgrades.md)), not only what the change router
  selects. Once they pass, its `release` job raises `VERSION`, moves the
  entries under `## <version>` below an empty `## Unreleased`, sets the
  sample client's `toolkit.env` to it, commits "Release v<version>" to main,
  tags it `v<version>` and publishes a GitHub release with the notes. A push
  with an empty `## Unreleased` releases nothing. When main moved on while
  the checks ran, the newer push's run releases both.
- **The version comes from the entries.** An entry that starts with
  "Breaking:" raises the first number, as 0076 defines it. A release whose
  entries all start with "Fix:" raises the last number. Any other release
  raises the middle one.
- **Only the release job changes `VERSION` and the sample pin.** The change
  router refuses any other commit that changes them, and leaves them out of
  a later change's checks, since the release ran every check first.
- **Each GitHub release starts with what an upgrade takes:** "restart only"
  when every entry says "Upgrade step: none" and none is breaking, or "needs
  steps" with the entries to do first.
- **A machine builds a version's images from its tag**, with
  `./scripts/platform local release v<version>`.

## Consequences

- A client can pin any change soon after it merges, and every release has a
  tag and notes on GitHub.
- A push with changelog entries takes the full check, about 40 minutes, and
  a run on main is no longer cancelled by a newer push.
- Versions climb faster. A client should move often, so an upgrade never
  piles up many steps.
- The release commit lands after the push, so a developer pulls before the
  next push to main.
