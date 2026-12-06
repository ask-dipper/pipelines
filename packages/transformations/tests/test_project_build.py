"""The shared synthetic build covers the whole project (ADR 0026)."""

import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence
from tests.model_build import rows
from tests.project_build import NAMESPACE, ProjectBuild

# The shared build executes every node, so any node change runs this test.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")
SCHEMA = f"{NAMESPACE}_staging"


def test_project_builds_through_the_model_gates(
    project_build: ProjectBuild,
) -> None:
    """The build passed the model gates and ran every kind of check."""
    results = mapping(read_json(project_build.target / "run_results.json"))
    kinds = {
        str(mapping(result)["unique_id"]).split(".")[0]
        for result in sequence(results["results"])
    }
    assert {"model", "test", "unit_test"} <= kinds


def test_every_customer_staging_model_stages_rows(
    project_build: ProjectBuild,
) -> None:
    """The customer fixtures feed only this build, so it holds each customer
    staging model to at least one row: a filter or join that drops every row
    fails here. The order models' rows are checked by their own tests."""
    results = mapping(read_json(project_build.target / "run_results.json"))
    staged = sorted(
        node.rpartition(".")[2]
        for node in (
            str(mapping(result)["unique_id"]) for result in sequence(results["results"])
        )
        if node.startswith("model.") and ".stg_shopify_customers__" in node
    )
    assert len(staged) >= 8
    empty = [
        model
        for model in staged
        if rows(project_build.database, f"select count(*) from {SCHEMA}.{model}")
        == [(0,)]
    ]
    assert empty == []
