"""What users of the toolkit may rely on in the transformations code location:
the jobs that may be started by hand, with each op's run settings, and which
of them delete (ADR 0061).

This test keeps ``tests/fixtures/contract/jobs.json`` and
``tests/fixtures/contract/drop_jobs.json``, the reviewed records, equal to
the definitions; ``scripts/contract.py`` joins them into ``contract.json`` as
``dbt_jobs`` and, beside ingestion's, ``drop_jobs``. After a deliberate
change, review the diff and regenerate with::

    UPDATE_CONTRACT=1 uv run pytest tests/test_jobs_contract.py
"""

import json
import os
from pathlib import Path
from typing import cast

from analytics_client_config.run_tags import JOB_ROLE, RUN_LANE, STARTABLE
from dagster._config import ConfigType, ConfigTypeKind
from dagster._config import Field as DagsterField

from analytics_transformations.definitions import defs
from analytics_transformations.defs import dbt_check_drop, dbt_model_drop

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract" / "jobs.json"
DROPS = SNAPSHOT.with_name("drop_jobs.json")
# Each drop job and what its run reports.
DROP_METADATA = {
    dbt_check_drop.JOB_NAME: dbt_check_drop.METADATA,
    dbt_model_drop.JOB_NAME: dbt_model_drop.METADATA,
}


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


def test_only_the_project_build_is_offered_as_a_build() -> None:
    assert {
        job.name: job.tags.get(JOB_ROLE)
        for job in defs().resolve_all_job_defs()
        if STARTABLE.items() <= job.tags.items()
    } == {
        "dbt_build": "build",
        "dbt_check": "check",
        "dbt_rules": "check",
        "dbt_history_trim_check": "check",
        "dbt_check_drop": "maintenance",
        "dbt_model_drop": "maintenance",
    }


def test_the_jobs_record_matches_the_code() -> None:
    record = {"tag": STARTABLE, "jobs": jobs()}
    text = json.dumps(record, indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(text)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert SNAPSHOT.read_text() == text


def drop_jobs() -> dict[str, dict[str, object]]:
    found = jobs()
    return {
        name: {
            "settings": found[name],
            "lane": defs().resolve_job_def(name).tags[RUN_LANE],
            "metadata": list(metadata),
        }
        for name, metadata in sorted(DROP_METADATA.items())
    }


def test_the_drop_jobs_record_matches_the_code() -> None:
    text = json.dumps(drop_jobs(), indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = DROPS.write_text(text)
    assert DROPS.is_file(), "No contract record; see this module's docstring"
    assert DROPS.read_text() == text
