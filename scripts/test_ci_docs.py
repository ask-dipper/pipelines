"""Offline regression checks for conservative CI routing."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from ci_docs import (
    UPGRADE_PATHS,
    check_changelog,
    is_doc,
    needs_upgrade,
    select_dbt_checks,
    select_lanes,
)


class RoutingTests(unittest.TestCase):
    def test_lane_selection(self) -> None:
        all_lanes = [
            "ingestion",
            "transformations",
            "client-config",
            "sample-client",
        ]
        cases: list[tuple[list[str], tuple[list[str], bool]]] = [
            (["README.md"], ([], False)),
            (["packages/ingestion/tests/test_source.py"], (["ingestion"], False)),
            (
                ["packages/transformations/dbt/models/orders.sql"],
                (["transformations", "sample-client"], True),
            ),
            (["packages/ingestion/uv.lock"], (["ingestion"], True)),
            (
                [
                    "packages/ingestion/tests/test_source.py",
                    "packages/transformations/tests/test_orders.py",
                ],
                (["ingestion", "transformations"], False),
            ),
            (
                [
                    "packages/ingestion/tests/test_source.py",
                    "packages/transformations/dbt/models/orders.sql",
                ],
                (["ingestion", "transformations", "sample-client"], True),
            ),
            # The transformations tests also check the sample client's project.
            (
                ["examples/sample-client/transform/models/marts/fct_orders__daily.sql"],
                (["transformations", "sample-client"], True),
            ),
            (["examples/sample-client/README.md"], ([], False)),
            (
                ["packages/client-config/tests/test_config.py"],
                (["client-config"], False),
            ),
            (["packages/client-config/src/x.py"], (all_lanes, True)),
            (["scripts/check-python.sh"], (all_lanes, True)),
            (["deploy/compose/ci.yaml"], (all_lanes, True)),
            (["unknown"], (all_lanes, True)),
            ([], (all_lanes, True)),
            # No package reads these; check.sh checks them before any package.
            (["CHANGELOG.md"], ([], False)),
            (["ROADMAP.md", "GLOSSARY.md"], ([], False)),
            (["size-limits.json", "suppressions.json"], ([], False)),
            ([".agents/skills/release/SKILL.md"], ([], False)),
            (
                ["CHANGELOG.md", "packages/ingestion/src/x.py"],
                (["ingestion"], True),
            ),
            (["CHANGELOG.md", "contract.json"], (all_lanes, True)),
        ]
        for paths, expected in cases:
            self.assertEqual(select_lanes(paths), expected, paths)

    def test_upgrade_rehearsal_selection(self) -> None:
        cases: list[tuple[list[str], bool]] = [
            # An unknown change rehearses.
            ([], True),
            # A release was rehearsed before it was made (ADR 0082).
            (["VERSION", "examples/sample-client/toolkit.env"], False),
            (["scripts/platform.d/upgrade.sh"], True),
            (["deploy/compose/compose.yaml"], True),
            (["packages/ingestion/src/analytics_ingestion/kit/migrations.py"], True),
            (["packages/ingestion/tests/fixtures/raw_schema_names.json"], True),
            (["README.md", "packages/ingestion/tests/upgrade_rows.py"], True),
            # Every other change leaves the rehearsal to the nightly run.
            (["packages/ingestion/src/analytics_ingestion/kit/windowed.py"], False),
            (["packages/client-config/src/analytics_client_config/x.py"], False),
            (["scripts/check-python.sh"], False),
            (["deploy/compose/README.md"], False),
            (["unknown"], False),
        ]
        for paths, expected in cases:
            self.assertEqual(needs_upgrade(paths), expected, paths)

    def test_release_files_select_no_checks(self) -> None:
        release = ["VERSION", "CHANGELOG.md", "examples/sample-client/toolkit.env"]
        self.assertEqual(select_lanes(release), ([], False))
        self.assertEqual(select_dbt_checks(release), "none")

    def test_a_rehearsal_file_selects_integration(self) -> None:
        self.assertEqual(
            select_lanes(["packages/ingestion/tests/upgrade_rows.py"]),
            (["ingestion"], True),
        )

    def test_every_upgrade_path_exists(self) -> None:
        root = Path(__file__).resolve().parent.parent
        for path in UPGRADE_PATHS:
            self.assertTrue((root / path).exists(), path)

    def test_dbt_check_selection(self) -> None:
        dbt = "packages/transformations/dbt"
        cases: list[tuple[list[str], str]] = [
            # Changes that cannot affect dbt results run no dbt project tests.
            (["README.md"], "none"),
            (["packages/transformations/README.md"], "none"),
            (["packages/client-config/README.md"], "none"),
            (["packages/client-config/tests/test_config.py"], "none"),
            (["examples/sample-client/README.md"], "none"),
            (["packages/ingestion/src/source.py"], "none"),
            (["deploy/dagster/workspace.yaml"], "none"),
            (["deploy/compose/local.yaml"], "none"),
            (["deploy/compose/ci.yaml"], "none"),
            (["scripts/run_context.py"], "none"),
            (["ruff.toml"], "none"),
            (
                [
                    "deploy/dagster/instances/duckdb/dagster.yaml",
                    "docs/adrs/example.md",
                ],
                "none",
            ),
            # dbt nodes and imported Python are compared with the base.
            ([f"{dbt}/models/marts/fct_orders.sql"], "changed"),
            ([f"{dbt}/macros/money.sql", f"{dbt}/tests/check.sql"], "changed"),
            ([f"{dbt}/seeds/s.csv", f"{dbt}/snapshots/s.sql"], "changed"),
            ([f"{dbt}/analyses/a.sql"], "changed"),
            (["packages/transformations/tests/test_orders.py"], "changed"),
            (["packages/transformations/tests/conftest.py"], "changed"),
            (
                ["packages/transformations/src/analytics_transformations/pii.py"],
                "all",
            ),
            (
                ["packages/ingestion/src/source.py", f"{dbt}/models/orders.sql"],
                "changed",
            ),
            # Project settings, data files, and the check environment run all.
            ([f"{dbt}/dbt_project.yml"], "all"),
            ([f"{dbt}/profiles.yml"], "all"),
            ([f"{dbt}/packages.yml"], "all"),
            (["packages/transformations/tests/fixtures/rows.csv"], "all"),
            (
                [
                    (
                        "packages/transformations/src/analytics_transformations/"
                        "source_fields.json"
                    )
                ],
                "all",
            ),
            (["packages/client-config/src/analytics_client_config/config.py"], "all"),
            (["packages/client-config/pyproject.toml"], "all"),
            (["packages/client-config/uv.lock"], "all"),
            (["examples/sample-client/client.yaml"], "all"),
            (["examples/sample-client/transform/dbt_project.yml"], "all"),
            (["packages/transformations/pyproject.toml"], "all"),
            (["packages/transformations/uv.lock"], "all"),
            (["packages/transformations/lineage/uv.lock"], "all"),
            (["packages/transformations/.sqlfluff"], "all"),
            (["deploy/compose/Dockerfile.python"], "all"),
            (["deploy/compose/compose.yaml"], "all"),
            (["scripts/check-python.sh"], "all"),
            (["scripts/platform"], "all"),
            (["scripts/platform.d/check.sh"], "all"),
            (["scripts/ci_docs.py"], "all"),
            ([f"{dbt}/models/orders.sql", "packages/transformations/uv.lock"], "all"),
            # An unknown diff runs everything.
            ([], "all"),
        ]
        for paths, expected in cases:
            self.assertEqual(select_dbt_checks(paths), expected, paths)

    def test_documentation_paths(self) -> None:
        for path in [
            "README.md",
            "REVIEW.md",
            "docs/adrs/example.md",
            "packages/ingestion/README.md",
            "examples/sample-client/README.md",
            "examples/sample-client/transform/README.md",
            ".agents/AGENTS.md",
            ".agents/instructions/scripts/AGENTS.md",
            ".agents/skills/release/SKILL.md",
            "CHANGELOG.md",
            "ROADMAP.md",
            "GLOSSARY.md",
        ]:
            self.assertTrue(is_doc(path), path)

    def test_runtime_and_unknown_paths(self) -> None:
        for path in [
            "packages/transformations/dbt/models/schema.yml",
            ".agents/mcp.json",
            ".agents/skills/tool/run.py",
            "docs/tool.py",
            "unknown.md",
            ".github/workflows/secret-scan.yml",
        ]:
            self.assertFalse(is_doc(path), path)

    def test_contract_change_needs_a_changelog_entry(self) -> None:
        check_changelog(["contract.json", "CHANGELOG.md"])
        check_changelog(["CHANGELOG.md"])
        check_changelog(["packages/ingestion/src/source.py"])
        with self.assertRaisesRegex(ValueError, r"CHANGELOG\.md"):
            check_changelog(["contract.json", "packages/ingestion/src/source.py"])

    def test_git_routing_and_documentation_failures(self) -> None:  # noqa: PLR0915  # existing complexity; split when next changed
        script = Path(__file__).with_name("ci_docs.py").resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", *args],
                    cwd=root,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            def classify(base: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    [sys.executable, str(script), base, "HEAD"],
                    cwd=root,
                    capture_output=True,
                    text=True,
                )

            git("init")
            git("config", "user.email", "ci@example.invalid")
            git("config", "user.name", "CI test")
            (root / "README.md").write_text("Initial\n")
            git("add", ".")
            git("commit", "-m", "initial")
            base = git("rev-parse", "HEAD")
            (root / "README.md").write_text("Updated\n")
            git("commit", "-am", "docs")
            self.assertEqual(classify(base).stdout.splitlines()[0], "docs_only=true")
            self.assertEqual(
                classify("missing-revision").stdout.splitlines()[0], "docs_only=false"
            )
            self.assertEqual(classify("HEAD").stdout.splitlines()[0], "docs_only=false")
            (root / "runtime.py").write_text("pass\n")
            git("add", ".")
            git("commit", "-m", "mixed")
            self.assertEqual(classify(base).stdout.splitlines()[0], "docs_only=false")
            before_rename = git("rev-parse", "HEAD")
            git("mv", "runtime.py", "AGENTS.md")
            git("commit", "-m", "rename")
            self.assertEqual(
                classify(before_rename).stdout.splitlines()[0], "docs_only=false"
            )
            (root / "README.md").write_text("[broken](missing.md)\n")
            git("commit", "-am", "broken link")
            self.assertNotEqual(classify(base).returncode, 0)
            (root / "README.md").write_text("[external](https://example.com)\n")
            (root / "AGENTS.md").unlink()
            (root / "AGENTS.md").symlink_to("missing.md")
            git("add", ".")
            git("commit", "-m", "broken symlink")
            self.assertNotEqual(classify(base).returncode, 0)
            (root / "AGENTS.md").unlink()
            (root / "AGENTS.md").write_text("Guide\n")
            git("add", ".")
            git("commit", "-m", "fix symlink")
            self.assertEqual(classify(base).returncode, 0)
            # is_doc controls lane selection, not link coverage. Non-README
            # runbooks outside docs/ must still reject broken local links.
            runbook = root / "deploy/dagster/runbook.md"
            runbook.parent.mkdir(parents=True)
            runbook.write_text("[broken](missing.md)\n")
            git("add", ".")
            git("commit", "-m", "broken runbook link")
            self.assertNotEqual(classify(base).returncode, 0)
            runbook.write_text("[root](../../README.md)\n")
            git("commit", "-am", "fix runbook link")
            self.assertEqual(classify(base).returncode, 0)
            # `.agents/` is the only shared agent directory (AGENTS.md).
            (root / ".agent").mkdir()
            (root / ".agent" / "notes.md").write_text("Notes\n")
            git("add", ".")
            git("commit", "-m", "singular agent directory")
            result = classify(base)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(".agent/", result.stderr)

    def test_working_tree_and_full_routing(self) -> None:
        script = Path(__file__).with_name("ci_docs.py").resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", "-c", "user.email=ci@example.invalid"]
                    + ["-c", "user.name=CI test", "-c", "commit.gpgsign=false"]
                    + list(args),
                    cwd=root,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            def route(*args: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    [sys.executable, str(script), *args],
                    cwd=root,
                    capture_output=True,
                    text=True,
                )

            model = root / "packages/transformations/dbt/models/orders.sql"
            model.parent.mkdir(parents=True)
            model.write_text("select 1\n")
            # A link shown as inline code is an example, not a link.
            (root / "README.md").write_text("Write `[old](path)` to link.\n")
            git("init")
            git("add", ".")
            git("commit", "-m", "initial")
            base = git("rev-parse", "HEAD")

            # With only a base, uncommitted and untracked files are routed.
            model.write_text("select 2\n")
            result = route(base)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(
                'packages=["transformations", "sample-client"]', result.stdout
            )
            self.assertIn("dbt_checks=changed", result.stdout)
            git("checkout", "--", ".")
            (root / "packages/ingestion/src").mkdir(parents=True)
            (root / "packages/ingestion/src/source.py").write_text("pass\n")
            result = route(base)
            self.assertIn('packages=["ingestion"]', result.stdout)
            self.assertIn("dbt_checks=none", result.stdout)
            (root / "packages/ingestion/src/source.py").unlink()

            # A contract change without a CHANGELOG.md entry fails.
            (root / "contract.json").write_text("{}\n")
            result = route(base)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("CHANGELOG.md", result.stderr)
            (root / "CHANGELOG.md").write_text("## Unreleased\n")
            self.assertEqual(route(base).returncode, 0)

            # An unchanged broken link fails only the full check.
            (root / "docs").mkdir()
            (root / "docs/old.md").write_text("[broken](missing.md)\n")
            git("add", ".")
            git("commit", "-m", "broken link")
            head = git("rev-parse", "HEAD")
            model.write_text("select 3\n")
            self.assertEqual(route(head).returncode, 0)
            git("checkout", "--", ".")
            result = route()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("docs/old.md", result.stderr)
            (root / "docs/old.md").write_text("Fixed\n")
            git("commit", "-am", "fix link")

            # Without a base, every check runs.
            result = route()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(
                'packages=["ingestion", "transformations", "client-config", '
                '"sample-client"]',
                result.stdout,
            )
            self.assertIn("dbt_checks=all", result.stdout)
            self.assertEqual(route("a", "b", "c").returncode, 2)

    def test_only_a_tagged_release_changes_release_files(self) -> None:
        script = Path(__file__).with_name("ci_docs.py").resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", "-c", "user.email=ci@example.invalid"]
                    + ["-c", "user.name=CI test", "-c", "commit.gpgsign=false"]
                    + list(args),
                    cwd=root,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            def route(*args: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    [sys.executable, str(script), *args],
                    cwd=root,
                    capture_output=True,
                    text=True,
                )

            def write(version: str, unreleased: str) -> None:
                (root / "VERSION").write_text(f"{version}\n")
                (root / "CHANGELOG.md").write_text(
                    f"# Changelog\n\n## Unreleased\n{unreleased}\n"
                    f"## {version}\n\n- A change. Upgrade step: none.\n"
                )
                (pin.parent).mkdir(parents=True, exist_ok=True)
                pin.write_text(f"TOOLKIT_VERSION={version}\n")

            pin = root / "examples/sample-client/toolkit.env"
            write("1.0.0", "")
            git("init")
            git("add", ".")
            git("commit", "-m", "initial")
            base = git("rev-parse", "HEAD")

            # An uncommitted change to VERSION fails.
            (root / "VERSION").write_text("1.1.0\n")
            result = route(base)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Only the release job", result.stderr)

            # A committed release without its tag fails; with the tag it passes.
            write("1.1.0", "")
            git("commit", "-am", "Release v1.1.0")
            result = route(base, "HEAD")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("No tag v1.1.0", result.stderr)
            git("tag", "v1.1.0")
            result = route(base, "HEAD")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("upgrade=false", result.stdout)

            # A tagged commit that leaves entries under Unreleased fails.
            write("1.2.0", "\n- Left behind.\n")
            git("commit", "-am", "Hand-made")
            git("tag", "v1.2.0")
            result = route(base, "HEAD")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("is not a release", result.stderr)


if __name__ == "__main__":
    unittest.main()
