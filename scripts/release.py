"""The release a passing push to main makes (ADR 0082).

The workflow runs it. `--pending` prints whether "## Unreleased" in CHANGELOG.md
has entries. `--cut NOTES` raises VERSION, sets the sample client's pin to it,
moves the entries under the new version, writes the GitHub release's notes to
NOTES and prints the version. `--nightly-notes COMMIT NOTES` writes the
nightly prerelease's notes. `--section VERSION` prints a released version's
changelog section, which publishes a past release. The workflow commits, tags,
pushes and publishes.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEMVER = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)")
# scripts/release-names.env, which the shell scripts and the workflow source.
NAMES = dict(
    line.split("=", 1)
    for line in (ROOT / "scripts/release-names.env").read_text().splitlines()
    if line and not line.startswith("#")
)
TAG_PREFIX = NAMES["RELEASE_TAG_PREFIX"]
WORKFLOW = NAMES["RELEASE_WORKFLOW"]
PIN_FILE = "examples/sample-client/toolkit.env"
PIN = re.compile(r"^TOOLKIT_VERSION=.*$", re.MULTILINE)


def sections(changelog: str) -> list[tuple[str, str]]:
    """Each "## " heading of the changelog with its trimmed body, in order."""
    found: list[tuple[str, str]] = []
    for part in re.split(r"^## ", changelog, flags=re.MULTILINE)[1:]:
        heading, _, body = part.partition("\n")
        found.append((heading.strip(), body.strip()))
    return found


def unreleased(changelog: str) -> str:
    """The entries under "## Unreleased", which must come above every version."""
    first = next(iter(sections(changelog)), None)
    if first is None or first[0] != "Unreleased":
        message = 'CHANGELOG.md starts with "## Unreleased", above every version.'
        raise ValueError(message)
    return first[1]


def pending(changelog: str) -> bool:
    """Whether "## Unreleased" has entries, so a passing push makes a release."""
    return unreleased(changelog) != ""


def section(changelog: str, version: str) -> str:
    """The changelog section of a released version."""
    for heading, body in sections(changelog):
        if heading == version:
            return body
    message = f'CHANGELOG.md has no "## {version}" section.'
    raise ValueError(message)


def entries(text: str) -> list[str]:
    """The bullets of a changelog section, without their "- ", wrapped lines kept."""
    parts = re.split(r"^- ", text, flags=re.MULTILINE)[1:]
    return [entry.strip() for entry in parts if entry.strip()]


def breaking(entry: str) -> bool:
    return entry.startswith("Breaking:")


def needs_step(entry: str) -> bool:
    """Whether an entry asks more of an upgrade than moving the pin and restarting."""
    step = re.search(r"Upgrade\s+step:\s*(\S+)", entry)
    return breaking(entry) or step is None or re.match(r"none\b", step[1]) is None


def next_version(version: str, changes: list[str]) -> str:
    """The version after this one: a breaking change raises the first number,
    a release of fixes only the last, and anything else the middle."""
    parts = SEMVER.fullmatch(version)
    if parts is None:
        message = f"VERSION is {version}, not MAJOR.MINOR.PATCH."
        raise ValueError(message)
    major, minor, patch = (int(part) for part in parts.groups())
    if any(breaking(entry) for entry in changes):
        return f"{major + 1}.0.0"
    if changes and all(entry.startswith("Fix:") for entry in changes):
        return f"{major}.{minor}.{patch + 1}"
    return f"{major}.{minor + 1}.0"


def cut(changelog: str, version: str) -> str:
    """The changelog with the Unreleased entries under "## VERSION", below an
    empty "## Unreleased"."""
    body = unreleased(changelog)
    if not body:
        message = '"## Unreleased" is empty, so there is nothing to release.'
        raise ValueError(message)
    heading = re.search(r"^## Unreleased$", changelog, flags=re.MULTILINE)
    if heading is None:
        message = 'CHANGELOG.md has no "## Unreleased" heading.'
        raise ValueError(message)
    start = heading.start()
    end = changelog.find("\n## ", start)
    rest = "" if end == -1 else f"\n{changelog[end + 1 :]}"
    return f"{changelog[:start]}## Unreleased\n\n## {version}\n\n{body}\n{rest}"


def release_problems(version: str, changelog: str, pin: str) -> list[str]:
    """Why a commit with these files is not a release of this version: its
    section the newest, under an empty Unreleased, and the sample client on it."""
    if SEMVER.fullmatch(version) is None:
        return [f"VERSION is {version}, not MAJOR.MINOR.PATCH."]
    found = sections(changelog)
    problems: list[str] = []
    if not found or found[0][0] != "Unreleased":
        problems.append('CHANGELOG.md does not start with "## Unreleased".')
    elif found[0][1]:
        problems.append('"## Unreleased" has entries; a release leaves it empty.')
    if len(found) < 2 or found[1][0] != version:
        problems.append(f'"## {version}" is not the newest section.')
    pinned = PIN.search(pin)
    if pinned is None or pinned[0] != f"TOOLKIT_VERSION={version}":
        problems.append(f"{PIN_FILE} does not pin {version}.")
    return problems


def notes(version: str, body: str) -> str:
    """The GitHub release's notes: whether a client moves to it with a restart
    alone, or which entries need a step, then the version's changes."""
    move = (
        "build its images with "
        f"`./scripts/platform local release {TAG_PREFIX}{version}`, set "
        f"`TOOLKIT_VERSION={version}` in the client's `toolkit.env`, run its "
        "`./check`, and restart its stack (`pnpm client:restart <client>` in Dipper)"
    )
    steps = [entry for entry in entries(body) if needs_step(entry)]
    if not steps:
        return (
            f"**Upgrade: restart only.** No change needs an upgrade step: {move}."
            f"\n\n## Changes\n\n{body}\n"
        )
    listed = "\n".join(f"- {entry}" for entry in steps)
    return (
        "**Upgrade: needs steps.** Do each of these steps before the restart, "
        f"unless it says to do it after. Then {move}:\n\n{listed}"
        f"\n\n## Changes\n\n{body}\n"
    )


def nightly_notes(commit: str, changelog: str) -> str:
    """The nightly prerelease's notes: its commit and the changes no stable
    release has yet."""
    body = unreleased(changelog) or "No changes since the latest release."
    return (
        f"**Nightly build of {commit}.** It passed the checks its changes need; "
        "a stable release runs every check first. To run it, build its images "
        "with `./scripts/platform local release nightly` and set "
        "`TOOLKIT_VERSION=nightly` in the client's `toolkit.env`."
        f"\n\n## Unreleased changes\n\n{body}\n"
    )


def release(notes_path: Path, root: Path = ROOT) -> str:
    """Write the release into VERSION, CHANGELOG.md and the sample pin."""
    changelog = (root / "CHANGELOG.md").read_text()
    body = unreleased(changelog)
    version = next_version((root / "VERSION").read_text().strip(), entries(body))
    released = cut(changelog, version)
    pin = PIN.sub(f"TOOLKIT_VERSION={version}", (root / PIN_FILE).read_text())
    problems = release_problems(version, released, pin)
    if problems:
        raise ValueError("\n".join(problems))
    (root / "VERSION").write_text(f"{version}\n")
    (root / "CHANGELOG.md").write_text(released)
    (root / PIN_FILE).write_text(pin)
    notes_path.write_text(notes(version, body))
    return version


def main() -> None:
    arguments = sys.argv[1:]
    changelog = (ROOT / "CHANGELOG.md").read_text()
    if arguments == ["--pending"]:
        print(str(pending(changelog)).lower())
    elif len(arguments) == 2 and arguments[0] == "--cut":
        print(release(Path(arguments[1]).resolve()))
    elif len(arguments) == 3 and arguments[0] == "--nightly-notes":
        Path(arguments[2]).write_text(nightly_notes(arguments[1], changelog))
    elif len(arguments) == 2 and arguments[0] == "--section":
        print(section(changelog, arguments[1]))
    else:
        print(
            "Usage: release.py --pending | --cut NOTES | --section VERSION"
            " | --nightly-notes COMMIT NOTES",
            file=sys.stderr,
        )
        sys.exit(2)


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        print(error, file=sys.stderr)
        sys.exit(1)
