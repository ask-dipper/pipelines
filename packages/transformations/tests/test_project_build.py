"""The shared synthetic build covers the whole project (ADR 0026)."""

import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence
from tests.project_build import ProjectBuild

# The shared build executes every node, so any node change runs this test.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")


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
