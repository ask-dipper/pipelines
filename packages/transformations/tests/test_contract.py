"""What users of the toolkit may rely on in staging: every staging model with
its columns and their types.

Each model's YAML declares its columns and types, and the fixture builds check
them against what DuckDB builds (``validate_model_outputs``). This test keeps
``tests/fixtures/contract/staging.json``, the reviewed record, equal to those
declarations. The repository's ``contract.json`` is built from it and from the
other packages' records (``scripts/contract.py``). After a deliberate change,
review the diff and regenerate with::

    UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
"""

import json
import os
from pathlib import Path

from dbt.contracts.graph.nodes import ModelNode

from tests.dbt_selection import PROJECT_NAME, all_sources_manifest

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract" / "staging.json"


def staging() -> dict[str, dict[str, list[dict[str, str]]]]:
    """Staging models by their folder under ``models/staging``, the source's
    name, each with its columns in declared order."""
    found: dict[str, dict[str, list[dict[str, str]]]] = {}
    for node in all_sources_manifest().nodes.values():
        if not isinstance(node, ModelNode) or node.package_name != PROJECT_NAME:
            continue
        layer, source = node.fqn[1], node.fqn[2]
        if layer != "staging":
            continue
        columns: list[dict[str, str]] = []
        for name, column in node.columns.items():
            assert column.data_type, f"{node.name}.{name} declares no data_type"
            columns.append({"name": name, "type": column.data_type})
        found.setdefault(source, {})[node.name] = columns
    return {
        source: dict(sorted(models.items())) for source, models in sorted(found.items())
    }


def test_every_staging_column_declares_a_type() -> None:
    models = [model for source in staging().values() for model in source.values()]

    assert models
    assert all(columns for columns in models)


def test_the_contract_record_matches_the_models() -> None:
    record = {"schema": "<DBT_NAMESPACE>_staging", "by_source": staging()}
    found = json.dumps(record, indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(found)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert SNAPSHOT.read_text() == found
