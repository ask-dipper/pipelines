"""Offline regression checks for conservative CI routing."""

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
        cases: list[tuple[list[str] | None, tuple[list[str], bool]]] = [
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
            # An unknown change runs everything; no change runs nothing.
            (None, (all_lanes, True)),
            ([], ([], False)),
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
        cases: list[tuple[list[str] | None, bool]] = [
            # An unknown change rehearses; no change doesn't.
            (None, True),
            ([], False),
            # A release was rehearsed before it was made (ADR 0082).
            (["VERSION", "examples/sample-client/toolkit.env"], False),
            (["scripts/platform.d/upgrade.sh"], True),
            (["scripts/release-names.env"], True),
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
        cases: list[tuple[list[str] | None, str]] = [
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
            # An unknown diff runs everything; an empty one nothing.
            (None, "all"),
            ([], "none"),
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


if __name__ == "__main__":
    unittest.main()
