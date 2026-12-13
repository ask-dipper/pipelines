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


class GitRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git("init")
        self.git("config", "user.email", "ci@example.invalid")
        self.git("config", "user.name", "CI test")

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", "-c", "commit.gpgsign=false", *args],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def commit(self, message: str) -> str:
        self.git("add", ".")
        self.git("commit", "-m", message)
        return self.git("rev-parse", "HEAD")

    def route(self, *args: str) -> subprocess.CompletedProcess[str]:
        script = Path(__file__).with_name("ci_docs.py").resolve()
        return subprocess.run(
            [sys.executable, str(script), *args],
            cwd=self.root,
            capture_output=True,
            text=True,
        )

    def test_git_routing(self) -> None:
        (self.root / "README.md").write_text("Initial\n")
        base = self.commit("initial")
        (self.root / "README.md").write_text("Updated\n")
        self.commit("docs")
        self.assertEqual(
            self.route(base, "HEAD").stdout.splitlines()[0], "docs_only=true"
        )
        self.assertEqual(
            self.route("missing-revision", "HEAD").stdout.splitlines()[0],
            "docs_only=false",
        )
        self.assertEqual(
            self.route("HEAD", "HEAD").stdout.splitlines()[0], "docs_only=false"
        )
        (self.root / "runtime.py").write_text("pass\n")
        before_rename = self.commit("mixed")
        self.assertEqual(
            self.route(base, "HEAD").stdout.splitlines()[0], "docs_only=false"
        )
        self.git("mv", "runtime.py", "AGENTS.md")
        self.commit("rename")
        self.assertEqual(
            self.route(before_rename, "HEAD").stdout.splitlines()[0], "docs_only=false"
        )

    def test_documentation_failures(self) -> None:
        (self.root / "README.md").write_text("Initial\n")
        (self.root / "AGENTS.md").write_text("Guide\n")
        base = self.commit("initial")
        (self.root / "README.md").write_text("[broken](missing.md)\n")
        self.commit("broken link")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        (self.root / "README.md").write_text("[external](https://example.com)\n")
        (self.root / "AGENTS.md").unlink()
        (self.root / "AGENTS.md").symlink_to("missing.md")
        self.commit("broken symlink")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        (self.root / "AGENTS.md").unlink()
        (self.root / "AGENTS.md").write_text("Guide\n")
        self.commit("fix symlink")
        self.assertEqual(self.route(base, "HEAD").returncode, 0)
        # is_doc controls lane selection, not link coverage. Non-README
        # runbooks outside docs/ must still reject broken local links.
        runbook = self.root / "deploy/dagster/runbook.md"
        runbook.parent.mkdir(parents=True)
        runbook.write_text("[broken](missing.md)\n")
        self.commit("broken runbook link")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        runbook.write_text("[root](../../README.md)\n")
        self.commit("fix runbook link")
        self.assertEqual(self.route(base, "HEAD").returncode, 0)
        # `.agents/` is the only shared agent directory (AGENTS.md).
        (self.root / ".agent").mkdir()
        (self.root / ".agent" / "notes.md").write_text("Notes\n")
        self.commit("singular agent directory")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(".agent/", result.stderr)

    def test_working_tree_and_full_routing(self) -> None:
        model = self.root / "packages/transformations/dbt/models/orders.sql"
        model.parent.mkdir(parents=True)
        model.write_text("select 1\n")
        # A link shown as inline code is an example, not a link.
        (self.root / "README.md").write_text("Write `[old](path)` to link.\n")
        base = self.commit("initial")

        # With only a base, uncommitted and untracked files are routed.
        model.write_text("select 2\n")
        result = self.route(base)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('packages=["transformations", "sample-client"]', result.stdout)
        self.assertIn("dbt_checks=changed", result.stdout)
        self.git("checkout", "--", ".")
        (self.root / "packages/ingestion/src").mkdir(parents=True)
        (self.root / "packages/ingestion/src/source.py").write_text("pass\n")
        result = self.route(base)
        self.assertIn('packages=["ingestion"]', result.stdout)
        self.assertIn("dbt_checks=none", result.stdout)
        (self.root / "packages/ingestion/src/source.py").unlink()

        # A contract change without a CHANGELOG.md entry fails.
        (self.root / "contract.json").write_text("{}\n")
        result = self.route(base)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CHANGELOG.md", result.stderr)
        (self.root / "CHANGELOG.md").write_text("## Unreleased\n")
        self.assertEqual(self.route(base).returncode, 0)

        # An unchanged broken link fails only the full check.
        (self.root / "docs").mkdir()
        (self.root / "docs/old.md").write_text("[broken](missing.md)\n")
        head = self.commit("broken link")
        model.write_text("select 3\n")
        self.assertEqual(self.route(head).returncode, 0)
        self.git("checkout", "--", ".")
        result = self.route()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("docs/old.md", result.stderr)
        (self.root / "docs/old.md").write_text("Fixed\n")
        self.commit("fix link")

        # Without a base, every check runs.
        result = self.route()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            'packages=["ingestion", "transformations", "client-config", '
            '"sample-client"]',
            result.stdout,
        )
        self.assertIn("dbt_checks=all", result.stdout)
        self.assertEqual(self.route("a", "b", "c").returncode, 2)

    def test_only_a_tagged_release_changes_release_files(self) -> None:
        def write(version: str, unreleased: str) -> None:
            (self.root / "VERSION").write_text(f"{version}\n")
            (self.root / "CHANGELOG.md").write_text(
                f"# Changelog\n\n## Unreleased\n{unreleased}\n"
                f"## {version}\n\n- A change. Upgrade step: none.\n"
            )
            pin.parent.mkdir(parents=True, exist_ok=True)
            pin.write_text(f"TOOLKIT_VERSION={version}\n")

        pin = self.root / "examples/sample-client/toolkit.env"
        write("1.0.0", "")
        base = self.commit("initial")

        # An uncommitted change to VERSION fails.
        (self.root / "VERSION").write_text("1.1.0\n")
        result = self.route(base)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Only the release job", result.stderr)

        # A committed release without its tag fails; with the tag it passes.
        write("1.1.0", "")
        self.commit("Release v1.1.0")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("No tag v1.1.0", result.stderr)
        self.git("tag", "v1.1.0")
        result = self.route(base, "HEAD")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("upgrade=false", result.stdout)

        # A tagged commit that leaves entries under Unreleased fails.
        write("1.2.0", "\n- Left behind.\n")
        self.commit("Hand-made")
        self.git("tag", "v1.2.0")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a release", result.stderr)


if __name__ == "__main__":
    unittest.main()
