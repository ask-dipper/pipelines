"""What users of the toolkit may rely on in the transformations code location:
the jobs that may be started by hand, with each op's run settings.

This test keeps ``tests/fixtures/contract/jobs.json``, the reviewed record,
equal to the definitions; ``scripts/contract.py`` joins it into
``contract.json`` as ``dbt_jobs``. After a deliberate change, review the diff
and regenerate with::

    UPDATE_CONTRACT=1 uv run pytest tests/test_jobs_contract.py
"""

import json
import os
from pathlib import Path
from typing import cast

from dagster._config import ConfigType, ConfigTypeKind
from dagster._config import Field as DagsterField

from analytics_transformations.definitions import defs
from analytics_transformations.defs.dbt_build import STARTABLE

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract" / "jobs.json"


def type_name(kind: ConfigType) -> str:
    """A setting's type as an API client sends it: String, Int or Bool."""
    inner = kind.type_params
    if kind.kind in (ConfigTypeKind.NONEABLE, ConfigTypeKind.SCALAR_UNION) and inner:
        return type_name(inner[0])
    assert kind.given_name is not None
    return kind.given_name


def settings(node: object) -> dict[str, dict[str, object]]:
    """The run settings of one op, read from Dagster's untyped config schema."""
    schema = getattr(node, "config_schema", None)
    fields = cast(
        dict[str, DagsterField],
        getattr(getattr(schema, "config_type", None), "fields", None) or {},
    )
    return {
        name: {
            "type": type_name(declared.config_type),
            "required": bool(declared.is_required),
        }
        for name, declared in fields.items()
    }


def jobs() -> dict[str, dict[str, dict[str, dict[str, object]]]]:
    loaded = defs()
    found: dict[str, dict[str, dict[str, dict[str, object]]]] = {}
    for job in loaded.resolve_all_job_defs():
        if not STARTABLE.items() <= job.tags.items():
            continue
        assert job.description, f"{job.name} says nothing of what it does"
        ops = {node.name: settings(node) for node in job.all_node_defs}
        found[job.name] = {op: fields for op, fields in ops.items() if fields}
    return dict(sorted(found.items()))


def test_the_jobs_record_matches_the_code() -> None:
    record = {"tag": STARTABLE, "jobs": jobs()}
    text = json.dumps(record, indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(text)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert SNAPSHOT.read_text() == text
