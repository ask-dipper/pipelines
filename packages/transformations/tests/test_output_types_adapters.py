"""Declared decimal precision and scale must match the built output."""

import shutil
from pathlib import Path

import duckdb
import pytest

from analytics_transformations.manifest_values import mapping, read_json
from tests.model_build import build_models, validate_outputs

# A sample dbt project with copies of the real macros (ADR 0026).
pytestmark = pytest.mark.dbt(files=("dbt/macros",))
ROOT = Path(__file__).parents[1]
DRIFTS = ["decimal(18, 3)", "decimal(17, 2)"]


def ephemeral_project(tmp_path: Path) -> Path:
    """Fixture whose decimal column passes through an ephemeral model."""
    project = tmp_path / "project"
    _ = shutil.copytree(ROOT / "tests/fixtures/sample", project)
    _ = shutil.copytree(ROOT / "dbt/macros", project / "macros")
    intermediate = project / "models/intermediate"
    intermediate.mkdir()
    _ = (intermediate / "int_observations__identity.sql").write_text(
        "{{ config(materialized='ephemeral', schema='intermediate') }}\n"
        "select * from {{ ref('stg_fixture__observations') }}\n"
    )
    columns = (project / "models/staging/schema.yml").read_text()
    columns = columns.replace("stg_fixture__observations", "int_observations__identity")
    _ = (intermediate / "schema.yml").write_text(columns)
    mart = project / "models/marts/fct_observations.sql"
    _ = mart.write_text(
        mart.read_text().replace(
            "stg_fixture__observations", "int_observations__identity"
        )
    )
    return project


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, Path]:
    root = tmp_path_factory.mktemp("ephemeral-types")
    raw = root / "raw.duckdb"
    with duckdb.connect(str(raw)):
        pass
    project = ephemeral_project(root)
    target = build_models(raw, namespace="ci_eph", project=project)
    return raw, project, target


@pytest.mark.parametrize("declared", DRIFTS)
def test_duckdb_ephemeral_decimal_drift_fails_validation(
    built: tuple[Path, Path, Path], tmp_path: Path, declared: str
) -> None:
    raw, project, target = built
    model_id = "model.sample_fixture.int_observations__identity"
    manifest = mapping(read_json(target / "manifest.json"))
    nodes = mapping(manifest["nodes"])
    node = mapping(nodes[model_id])
    columns = mapping(node["columns"])
    # Change only the manifest's declaration. Use the build gate's own model
    # selection and SQL assembly, so accidentally omitting ephemerals fails.
    columns["observed_amount"] = mapping(columns["observed_amount"]) | {
        "data_type": declared
    }
    node["columns"] = columns
    nodes[model_id] = node
    manifest["nodes"] = nodes
    with pytest.raises(
        RuntimeError,
        match="int_observations__identity: actual output columns/types differ",
    ):
        validate_outputs(
            raw,
            manifest,
            namespace="ci_eph",
            project=project,
            target=tmp_path / "validation",
            timeout=90,
        )
