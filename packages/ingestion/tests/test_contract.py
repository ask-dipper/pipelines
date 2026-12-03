"""What users of the toolkit may rely on from ingestion: the jobs that are
safe to start by hand and which of them load history by day, the tags on
schedules whose cadence client.yaml sets, the coverage relation and the
settings files.

``tests/fixtures/contract.json`` is the reviewed record. The repository's
``contract.json`` is built from it and from the other packages' records
(``scripts/contract.py``). After a deliberate change, review the diff and
regenerate with::

    UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
"""

import json
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TypedDict, cast

import dagster as dg
import pytest
from analytics_client_config import HISTORY_TRIM_SOURCES
from analytics_client_config.lanes import PIPE_LANE, in_lane
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, RUN_LANE, STARTABLE
from dagster._config import ConfigType, ConfigTypeKind
from dagster._config import Field as DagsterField

from analytics_ingestion.client_pipes import check as pipe_check
from analytics_ingestion.client_pipes import failure as pipe_failure
from analytics_ingestion.client_pipes import load as pipe_load
from analytics_ingestion.client_pipes.code_rules import ALLOWED_IMPORTS
from analytics_ingestion.client_pipes.code_run import Limits
from analytics_ingestion.client_pipes.repository import (
    DEFAULT_FOLDER,
    FOLDER_VARIABLE,
    REPO_VARIABLE,
)
from analytics_ingestion.defs import client_pipes as pipe_defs
from analytics_ingestion.defs import google_sheets_tabs as sheet_tabs_defs
from analytics_ingestion.defs import raw_look as raw_look_defs
from analytics_ingestion.defs import raw_upgrade as raw_upgrade_defs
from analytics_ingestion.defs import (
    source_check,
    source_check_drop,
    source_drop,
    source_history_trim,
    source_table_drop,
)
from analytics_ingestion.kit import coverage, migration_plan, raw_look
from analytics_ingestion.kit.dagster import (
    CADENCE_SETTING,
    CADENCES_ALLOWED,
    DATASET,
    TIME_SETTING,
)
from analytics_ingestion.kit.runtime import SECRETS_ROOT, SECRETS_ROOT_VARIABLE
from analytics_ingestion.registry import default_registry
from analytics_ingestion.settings_forms import FORMS
from tests.source_environment import SHEETS_CONNECTION, SOURCES, VERACORE_CONNECTION
from tests.test_source_contract import load

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract.json"
# The fixture client's connection of each connection source; a client names
# its own.
CONNECTIONS = {
    "bigquery": "goodday",
    "snowflake": "heap",
    "google_sheets": SHEETS_CONNECTION,
    "veracore": VERACORE_CONNECTION,
}
# Startable jobs that no source's entry in client.yaml brings; the record
# lists each source's own under ``startable_jobs.by_source``.
SHARED_STARTABLE_JOBS = {
    "google_sheets_tabs",
    "raw_look",
    "raw_upgrade",
    "source_drop",
    "source_history_trim",
    "source_table_drop",
}


def general(job: str) -> str:
    """A job's name with the fixture's connection and per-table names made general."""
    job = job.replace(
        f"google_sheets_{SHEETS_CONNECTION}_products_",
        "google_sheets_<connection>_<table>_",
    )
    for source, name in CONNECTIONS.items():
        job = job.replace(f"{source}_{name}_", f"{source}_<connection>_")
    return job


def startable(loaded: dg.Definitions) -> set[str]:
    return {
        job.name
        for job in loaded.jobs or []
        if STARTABLE.items() <= (job.tags or {}).items()
    }


class Setting(TypedDict):
    type: str
    required: bool
    description: str | None


class Described(TypedDict):
    description: str | None
    settings: dict[str, dict[str, Setting]]


def type_name(kind: ConfigType) -> str:
    """A setting's type as an API client sends it: String, Int or Bool."""
    inner = kind.type_params
    if kind.kind in (ConfigTypeKind.NONEABLE, ConfigTypeKind.SCALAR_UNION) and inner:
        return type_name(inner[0])
    assert kind.given_name is not None
    return kind.given_name


def settings_of(node: object) -> dict[str, Setting]:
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
            "description": declared.description,
        }
        for name, declared in fields.items()
    }


def describe(loaded: dg.Definitions, name: str) -> Described:
    """A job's description and run settings, as Dagster's API reports them."""
    job = loaded.resolve_job_def(name)
    settings = {node.name: settings_of(node) for node in job.all_node_defs}
    return {
        "description": job.description,
        "settings": {op: found for op, found in settings.items() if found},
    }


def test_only_loads_the_lookups_and_source_drop_are_marked_startable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Reconciliation marks and purges records, history loads need a
    partition and the recovery trial is a development tool; none is marked.
    ``raw_look`` and ``google_sheets_tabs`` only read, and ``source_drop``
    refuses a source still on."""
    record = cast(
        dict[str, dict[str, dict[str, dict[str, object]]]],
        json.loads(SNAPSHOT.read_text()),
    )
    by_source = record["startable_jobs"]["by_source"]
    owned = {job for jobs in by_source.values() for job in jobs}
    found = {general(name) for name in startable(load(monkeypatch, tmp_path))}
    assert all(job.endswith("_load") for job in owned)
    assert found - owned == SHARED_STARTABLE_JOBS


def test_a_startable_job_says_what_it_does_and_what_each_setting_means(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = load(monkeypatch, tmp_path)

    undescribed: list[str] = []
    for name in sorted(startable(loaded)):
        described = describe(loaded, name)
        if not str(described["description"] or "").strip():
            undescribed.append(name)
        for op, fields in described["settings"].items():
            undescribed += [
                f"{name}.{op}.{field}"
                for field, declared in fields.items()
                if not str(declared["description"] or "").strip()
            ]
    assert undescribed == []


def pipe_load_job() -> dict[str, object]:
    """The load of a pipe client.yaml lists, with ``<pipe>`` for its name."""
    job = pipe_defs.job_name("<pipe>")
    tags = pipe_defs.cadence_tags("<pipe>")
    return {
        "listing": "pipes.<pipe>",
        "name": job,
        "tag": STARTABLE,
        "schedule": f"{job.removesuffix('_load')}_refresh_schedule",
        "cadence_setting": tags[CADENCE_SETTING],
        "time_setting": tags[TIME_SETTING],
        "cadences": list(in_lane(PIPE_LANE)),
        "ref": pipe_load.PUBLISHED,
        "dataset": pipe_load.dataset_name("<pipe>"),
        "metadata": ["commit", "dataset", "hosts", "tables", "rows"],
        "failure_metadata": list(pipe_failure.METADATA),
    }


def client_pipes() -> dict[str, object]:
    """Where a client's own pipes live, the job that checks a draft and the
    job that loads a published pipe."""
    loaded = source_check.build_definitions({REPO_VARIABLE: "/srv/client"})
    settings = describe(loaded, source_check.JOB_NAME)["settings"]
    return {
        "repository_variable": REPO_VARIABLE,
        "folder_variable": FOLDER_VARIABLE,
        "folder_default": DEFAULT_FOLDER,
        "file": "<folder>/<pipe>.yaml",
        "settings_file": "<pipe>.json",
        "python": {
            "file": "<folder>/<pipe>.py",
            "resource": {"python": "<function>"},
            "function": "def <function>(http, since=None)",
            "settings": "python.settings",
            "imports": sorted(ALLOWED_IMPORTS),
            "max_seconds": Limits().seconds,
            "max_requests": Limits().requests,
        },
        "check_job": {
            "name": source_check.JOB_NAME,
            "tag": STARTABLE,
            "settings": {
                op: {
                    field: {"type": found["type"], "required": found["required"]}
                    for field, found in fields.items()
                }
                for op, fields in settings.items()
            },
            "dataset": pipe_check.dataset_name("<pipe>"),
            "max_rows_per_resource": pipe_check.MAX_ROWS,
            "max_seconds": pipe_check.MAX_SECONDS,
            "sample_rows": pipe_check.SAMPLE_ROWS,
            "metadata": ["commit", "dataset", "hosts", "tables"],
            "failure_metadata": list(pipe_failure.METADATA),
        },
        "load_job": pipe_load_job(),
    }


def raw_look_job() -> dict[str, object]:
    """The job that looks at a raw dataset a load writes."""
    loaded = dg.Definitions(jobs=[raw_look_defs.job])
    settings = describe(loaded, raw_look_defs.JOB_NAME)["settings"]
    return {
        "name": raw_look_defs.JOB_NAME,
        "tag": STARTABLE,
        "settings": {
            op: {
                field: {"type": found["type"], "required": found["required"]}
                for field, found in fields.items()
            }
            for op, fields in settings.items()
        },
        "max_tables": raw_look.MAX_TABLES,
        "sample_rows": raw_look.SAMPLE_ROWS,
        "max_seconds": raw_look_defs.MAX_SECONDS,
        "metadata": ["dataset", "tables"],
    }


def raw_upgrade_job() -> dict[str, object]:
    """The job that brings a source's raw data up to a release, or previews it."""
    loaded = dg.Definitions(jobs=[raw_upgrade_defs.job])
    settings = describe(loaded, raw_upgrade_defs.JOB_NAME)["settings"]
    return {
        "name": raw_upgrade_defs.JOB_NAME,
        "tag": STARTABLE,
        "resource_tag": EXCLUSIVE_RESOURCE,
        "settings": {
            op: {
                field: {"type": found["type"], "required": found["required"]}
                for field, found in fields.items()
            }
            for op, fields in settings.items()
        },
        "max_seconds": raw_upgrade_defs.MAX_SECONDS,
        "metadata": {
            mode: list(keys) for mode, keys in raw_upgrade_defs.METADATA.items()
        },
        "actions": list(migration_plan.ACTIONS),
    }


def google_sheets_tabs_job() -> dict[str, object]:
    """The job that lists a spreadsheet's tabs, each by ID and title."""
    loaded = dg.Definitions(jobs=[sheet_tabs_defs.job])
    return {
        "name": sheet_tabs_defs.JOB_NAME,
        "tag": STARTABLE,
        "settings": typed(describe(loaded, sheet_tabs_defs.JOB_NAME)["settings"]),
        "max_seconds": sheet_tabs_defs.MAX_SECONDS,
        "metadata": list(sheet_tabs_defs.METADATA),
        "tab": ["tab_id", "title"],
    }


def typed(settings: dict[str, dict[str, Setting]]) -> dict[str, object]:
    """Each op's settings as the contract records them: type and whether
    required. Descriptions are read from Dagster."""
    return {
        op: {
            field: {"type": found["type"], "required": found["required"]}
            for field, found in fields.items()
        }
        for op, fields in settings.items()
    }


def drop_jobs() -> dict[str, object]:
    """The jobs that delete what a source or a check wrote (ADR 0061): a
    caller offers them as deletions, never as loads."""
    loaded = dg.Definitions.merge(
        source_check_drop.build_definitions({REPO_VARIABLE: "/srv/client"}),
        dg.Definitions(
            jobs=[source_table_drop.job, source_drop.job, source_history_trim.job]
        ),
    )
    jobs = {
        name: {
            "settings": typed(describe(loaded, name)["settings"]),
            "lane": loaded.resolve_job_def(name).tags[RUN_LANE],
            "metadata": list(metadata),
        }
        for name, metadata in (
            (source_table_drop.JOB_NAME, source_table_drop.METADATA),
            (source_check_drop.JOB_NAME, source_check_drop.METADATA),
            (source_drop.JOB_NAME, source_drop.METADATA),
            (source_history_trim.JOB_NAME, source_history_trim.METADATA),
        )
    }
    jobs[source_history_trim.JOB_NAME]["sources"] = {
        source: source_history_trim.resource(source)
        for source in sorted(HISTORY_TRIM_SOURCES)
    }
    return {"tag": STARTABLE, "jobs": jobs}


@pytest.mark.parametrize(
    ("build", "name"),
    [
        (source_check.build_definitions, source_check.JOB_NAME),
        (source_check_drop.build_definitions, source_check_drop.JOB_NAME),
    ],
)
def test_a_client_repository_job_says_what_it_does_and_what_each_setting_means(
    build: Callable[[Mapping[str, str]], dg.Definitions], name: str
) -> None:
    described = describe(build({REPO_VARIABLE: "/srv/client"}), name)
    assert str(described["description"] or "").strip()
    for fields in described["settings"].values():
        assert all(str(found["description"] or "").strip() for found in fields.values())


def history(loaded: dg.Definitions) -> dict[str, object]:
    """The startable jobs that load history by day, and the most days one run
    of a backfill takes. A user backfills a job over its daily partition keys;
    a job without partitions is absent."""
    by_job: dict[str, dict[str, int | None]] = {}
    formats: set[str] = set()
    for name in startable(loaded):
        job = loaded.resolve_job_def(name)
        partitions = job.partitions_def
        if partitions is None:
            continue
        # Users read only daily keys.
        assert isinstance(partitions, dg.DailyPartitionsDefinition), name
        formats.add(partitions.fmt)
        by_job[general(name)] = {
            "days_per_run": job.backfill_policy.max_partitions_per_run
        }
    [key_format] = formats
    return {
        "partitions": "daily",
        "key_format": key_format,
        "by_job": dict(sorted(by_job.items())),
    }


def fragment(monkeypatch: pytest.MonkeyPatch, root: Path) -> dict[str, object]:
    """Ingestion's part of the contract. A job belongs to the source whose
    removal from client.yaml removes it."""
    loaded = load(monkeypatch, root)
    every = startable(loaded)
    jobs: dict[str, dict[str, object]] = {}
    files: dict[str, str] = {}
    declarations = default_registry().declarations
    for source in sorted(SOURCES):
        without = startable(load(monkeypatch, root, (source,)))
        # Names, setting types and whether each is required are the
        # contract. Descriptions vary by client and are read from Dagster.
        jobs[source] = {
            general(name): {
                op: {
                    field: {"type": found["type"], "required": found["required"]}
                    for field, found in fields.items()
                }
                for op, fields in describe(loaded, name)["settings"].items()
            }
            for name in sorted(every - without)
        }
        files[source] = f"{declarations[source].settings.name}.json"
    assert set(files.values()) <= {f"{name}.json" for name in FORMS}
    return {
        "coverage": {
            "schema": coverage.SCHEMA,
            "relation": coverage.TABLE,
            "columns": [
                {"name": name, "type": kind}
                for name, (kind, _) in coverage.COLUMNS.items()
            ],
        },
        "startable_jobs": {
            "tag": STARTABLE,
            "dataset_tag": DATASET,
            "by_source": jobs,
            "history": history(loaded),
        },
        "schedule_tags": {
            "setting": CADENCE_SETTING,
            "cadences": CADENCES_ALLOWED,
            "time_setting": TIME_SETTING,
        },
        "client_pipes": client_pipes(),
        "raw_look": raw_look_job(),
        "raw_upgrade": raw_upgrade_job(),
        "google_sheets_tabs": google_sheets_tabs_job(),
        "drop_jobs": drop_jobs(),
        "secrets_folder": {
            "variable": SECRETS_ROOT_VARIABLE,
            "default": SECRETS_ROOT,
            "files": files,
            "forms": {f"{name}.json": form.record() for name, form in FORMS.items()},
        },
    }


def test_the_contract_record_matches_the_code(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    found = json.dumps(fragment(monkeypatch, tmp_path), indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(found)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert SNAPSHOT.read_text() == found
