"""Classify a Git diff and check changed docs and the changelog, without Docker.

Every path is relative to this tree's root, the current folder, which may be a
folder of a larger repository: changes outside it are left out. A change is a
list of paths, or None when it is unknown.
"""

import contextlib
import json
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

from release import PIN_FILE, TAG_PREFIX, WORKFLOW, release_problems


def is_doc(name: str) -> bool:
    path = Path(name)
    return name in {
        "README.md",
        "REVIEW.md",
        "engineering-standards.md",
        "AGENTS.md",
        "CHANGELOG.md",
        "ROADMAP.md",
        "GLOSSARY.md",
    } or (
        path.suffix == ".md"
        and (
            name.startswith(("docs/", ".agents/"))
            or (
                path.name in {"README.md", "AGENTS.md"}
                and name.startswith(
                    (
                        "packages/",
                        "examples/",
                        "deploy/",
                        "scripts/",
                        ".pi/",
                        ".claude/",
                    )
                )
            )
        )
    )


def packages(root: Path) -> tuple[str, ...]:
    """Every folder of ``packages/`` with a ``pyproject.toml``, so a new package
    is checked without being listed. Dagster code locations come first: they
    are the long checks, and ``check.sh`` runs the first two side by side."""
    found = sorted(path.parent.name for path in root.glob("packages/*/pyproject.toml"))

    def is_code_location(name: str) -> bool:
        return "[tool.dg]" in (root / "packages" / name / "pyproject.toml").read_text()

    return tuple(sorted(found, key=lambda name: not is_code_location(name)))


PACKAGES = packages(Path(__file__).resolve().parent.parent)
# The sample client's checks, run on an image built from the toolkit's
# transformations package.
SAMPLE_CLIENT = "sample-client"
LANES = (*PACKAGES, SAMPLE_CLIENT)
# Allowances that check.sh checks on every run, before any package; no
# package or image reads them.
ROOT_CHECKED = {"size-limits.json", "suppressions.json"}
# Only a release changes these (ADR 0082), after the full check and the
# upgrade rehearsal passed, so a later change's checks leave them out.
RELEASE_FILES = ("VERSION", PIN_FILE)


# What the upgrade rehearsal runs, and the code that upgrades a client's data
# (ADR 0075): a file, or a folder that ends in a slash. A change to any of
# them rehearses the upgrade; every other change leaves it to the nightly run.
UPGRADE_PATHS = (
    "scripts/platform",
    "scripts/platform.d/upgrade.sh",
    "scripts/platform.d/release.sh",
    # Names the tag of the release that the rehearsal starts from.
    "scripts/release-names.env",
    "scripts/upgrade_rehearsal.py",
    "scripts/run_context.py",
    "deploy/compose/",
    "packages/ingestion/src/analytics_ingestion/defs/raw_upgrade.py",
    "packages/ingestion/src/analytics_ingestion/kit/migration_files.py",
    "packages/ingestion/src/analytics_ingestion/kit/migration_gates.py",
    "packages/ingestion/src/analytics_ingestion/kit/migrations.py",
    "packages/client-config/src/analytics_client_config/migrations.py",
    "packages/client-config/src/analytics_client_config/legacy_state.py",
    "packages/ingestion/tests/upgrade_rows.py",
    "packages/ingestion/tests/history_trim_fixture.py",
    "packages/ingestion/tests/fixtures/raw_schema_names.json",
)


def needs_upgrade(names: list[str] | None) -> bool:
    """Whether a change needs the upgrade rehearsal; an unknown one does."""
    if names is None:
        return True
    folders = tuple(path for path in UPGRADE_PATHS if path.endswith("/"))
    return any(
        not is_doc(name) and (name in UPGRADE_PATHS or name.startswith(folders))
        for name in names
    )


def select_lanes(names: list[str] | None) -> tuple[list[str], bool]:
    if names is None:
        return list(LANES), True
    selected: set[str] = set()
    # The rehearsal is an integration check, also for a file under tests/.
    integration = needs_upgrade(names)
    for name in names:
        if is_doc(name) or name in ROOT_CHECKED or name in RELEASE_FILES:
            continue
        # Every Python package and image depends on the client configuration.
        if name.startswith("packages/client-config/") and not name.startswith(
            "packages/client-config/tests/"
        ):
            return list(LANES), True
        # The local stack runs the sample client, and the transformations
        # tests check its dbt project.
        if name.startswith("examples/sample-client/"):
            selected |= {"transformations", SAMPLE_CLIENT}
            integration = True
            continue
        for package in PACKAGES:
            if name.startswith(f"packages/{package}/"):
                selected.add(package)
                runtime = not name.startswith(f"packages/{package}/tests/")
                integration |= runtime
                if runtime and package == "transformations":
                    selected.add(SAMPLE_CLIENT)
                break
        else:
            # Shared tooling, deployment, new packages, and unknown files fan out.
            return list(LANES), True
    return [lane for lane in LANES if lane in selected], integration


TRANSFORMATIONS = "packages/transformations/"
# dbt state comparison covers these project folders (ADR 0026).
DBT_NODE_FOLDERS = ("models/", "macros/", "tests/", "seeds/", "snapshots/", "analyses/")
# The check environment and the routing itself.
DBT_ENVIRONMENT = {
    "deploy/compose/Dockerfile.python",
    # Defines the check services.
    "deploy/compose/compose.yaml",
    "scripts/check-python.sh",
    "scripts/platform",
    "scripts/platform.d/check.sh",
    "scripts/ci_docs.py",
}
DBT_CHECK_ORDER = ("none", "changed", "all")


def dbt_checks(name: str) -> str:
    """Which dbt project tests a changed path needs: none, changed, or all."""
    if name in DBT_ENVIRONMENT:
        return "all"
    if is_doc(name) or name in RELEASE_FILES:
        return "none"
    # These inputs sit outside the dbt project and its Python import graph.
    # Client configuration drives sources/targets; sample files are test fixtures.
    if name.startswith("examples/sample-client/") or (
        name.startswith("packages/client-config/")
        and not name.startswith("packages/client-config/tests/")
    ):
        return "all"
    if not name.startswith(TRANSFORMATIONS):
        return "none"
    path = name.removeprefix(TRANSFORMATIONS)
    if path.startswith("dbt/"):
        nodes = path.removeprefix("dbt/").startswith(DBT_NODE_FOLDERS)
        return "changed" if nodes else "all"
    # Tests compare the Python modules they import with the base.
    if path.startswith("tests/") and not path.startswith("tests/fixtures/"):
        return "changed" if path.endswith(".py") else "all"
    return "all"


def select_dbt_checks(names: list[str] | None) -> str:
    if names is None:
        return "all"
    checks = (dbt_checks(name) for name in names)
    return max(checks, key=DBT_CHECK_ORDER.index, default="none")


def git_paths(*args: str) -> list[str]:
    result = subprocess.run(["git", *args], check=True, capture_output=True)
    return [name.decode() for name in result.stdout.split(b"\0") if name]


def changed_paths(base: str, head: str | None = None) -> list[str]:
    """Paths that differ from base: in head, or in the working tree."""
    # No rename detection: both sides must qualify before skipping runtime checks.
    diff = ("diff", "--relative", "--no-renames", "--name-only", "-z")
    if head is not None:
        return git_paths(*diff, base, head)
    return git_paths(*diff, base) + git_paths(
        "ls-files", "--others", "--exclude-standard", "-z"
    )


def check_docs(names: list[str]) -> None:
    tracked = subprocess.run(
        ["git", "ls-files", "-z"],
        check=True,
        capture_output=True,
    ).stdout.split(b"\0")
    for name in tracked:
        if name:
            path = Path(name.decode())
            if path.parts[0] == ".agent":
                raise ValueError(f"Use .agents/ instead of .agent/: {path}")
            if path.is_symlink() and not path.exists():
                raise ValueError(f"Broken symlink: {path}")
    for name in names:
        path = Path(name)
        if path.suffix != ".md" or not path.is_file():
            continue
        path = path.resolve()
        contents = re.sub(r"```.*?```", "", path.read_text(), flags=re.DOTALL)
        contents = re.sub(r"`[^`\n]*`", "", contents)
        # Local inline and reference links outside code; external URLs and
        # heading anchors are intentionally excluded from this deterministic,
        # offline check.
        links = list(re.finditer(r"\]\(<?([^\s)>]+)", contents))
        links += list(
            re.finditer(r"^\s*\[[^\]]+\]:\s*<?([^\s>]+)", contents, re.MULTILINE)
        )
        for match in links:
            link = match.group(1)
            parsed = urlsplit(link)
            if parsed.scheme or parsed.netloc or not parsed.path:
                continue
            if not (path.parent / unquote(parsed.path)).exists():
                raise ValueError(f"{name}: missing link target {link}")


def check_changelog(names: list[str]) -> None:
    """A change to what users may rely on says so in the changelog (ADR 0042)."""
    if "contract.json" in names and "CHANGELOG.md" not in names:
        message = (
            "contract.json changed without CHANGELOG.md: add an entry under "
            "'## Unreleased' that says what changed and any upgrade step"
        )
        raise ValueError(message)


def git_text(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True
    ).stdout


def file_at(commit: str, name: str) -> str:
    """A file of this tree at a commit; empty when the commit has none."""
    return subprocess.run(
        ["git", "show", f"{commit}:./{name}"], capture_output=True, text=True
    ).stdout


def has_tree(commit: str) -> bool:
    """Whether a commit exists and has this tree, at the same place."""
    found = subprocess.run(
        ["git", "cat-file", "-e", f"{commit}:./"], stderr=subprocess.DEVNULL
    )
    return found.returncode == 0


def check_releases(base: str, head: str | None = None) -> None:
    """Only the release job changes VERSION and the sample pin (ADR 0082): each
    commit since base that changes them is a release with its tag, or a merge
    that brings one in with the same release files. A commit that adds this
    whole tree to a repository, or removes it, is neither."""
    rule = (
        f"Only the release job in {WORKFLOW} changes "
        f"{' or '.join(RELEASE_FILES)} (ADR 0082)."
    )
    if head is None and git_paths(
        "diff", "--name-only", "-z", "HEAD", "--", *RELEASE_FILES
    ):
        raise ValueError(f"A release file changed. {rule}")
    commits = git_text(
        *("rev-list", "--first-parent", f"{base}..{head or 'HEAD'}"),
        *("--", *RELEASE_FILES),
    )
    for commit in commits.split():
        if not has_tree(f"{commit}^1") or not has_tree(commit):
            continue
        version = file_at(commit, "VERSION").strip()
        tag = f"{TAG_PREFIX}{version}"
        # The commit itself and, for a merge, the commits it brings in.
        added = git_text("rev-list", f"{commit}^1..{commit}").split()
        tagged = git_text(
            "for-each-ref", "--format=%(objectname) %(*objectname)", f"refs/tags/{tag}"
        ).split()
        release = next((found for found in added if found in tagged), None)
        problems = release_problems(
            version,
            file_at(release or commit, "CHANGELOG.md"),
            file_at(commit, PIN_FILE),
        )
        if release is None:
            problems.append(f"No tag {tag} points at it, or at a commit it merges.")
        if problems:
            message = (
                f"{commit[:12]} changed a release file, but is not a release. "
                f"{rule} {' '.join(problems)}"
            )
            raise ValueError(message)


def main() -> None:
    """Route BASE HEAD, BASE and the working tree, or (no base) everything."""
    arguments = sys.argv[1:]
    if len(arguments) > 2:
        print("Usage: ci_docs.py [BASE [HEAD]]", file=sys.stderr)
        sys.exit(2)
    names: list[str] | None = None
    if arguments:
        with contextlib.suppress(subprocess.CalledProcessError, UnicodeError):
            names = changed_paths(*arguments)
    # An unknown change runs every check, including every Markdown link.
    check_docs(git_paths("ls-files", "-z", "*.md") if names is None else names)
    if names is not None:
        check_changelog(names)
        check_releases(*arguments)
    docs_only = names is not None and all(is_doc(name) for name in names)
    print(f"docs_only={str(docs_only).lower()}")
    packages, integration = select_lanes(names)
    print(f"packages={json.dumps(packages)}")
    print(f"integration={str(integration).lower()}")
    print(f"dbt_checks={select_dbt_checks(names)}")
    print(f"upgrade={str(needs_upgrade(names)).lower()}")


if __name__ == "__main__":
    main()
