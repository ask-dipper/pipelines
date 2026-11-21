"""Load a little of a client's pipe into a scratch dataset, and say what came.

``check_pipe`` reads the pipe at a commit, fills its sign-in from the pipe's
settings file, and loads at most ``MAX_ROWS`` rows from each resource within
``MAX_SECONDS`` into the dataset ``check_<pipe>``, replacing what an earlier
check left there. Every request goes only to the pipe's hosts. It never
touches the pipe's own dataset or state: each check is a new dlt pipeline that
starts with no state and is dropped afterwards.

The report names the commit and dataset and, for each table that loaded, its
row count, the columns and types dlt found, and up to ``SAMPLE_ROWS`` rows, so
a tool such as Dipper can show a preview and draft staging. Sample rows are
raw source rows and may hold personal data; the tool decides who sees them.
"""

import shutil
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import cast

from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.client_pipes.hosts import bound_session
from analytics_ingestion.client_pipes.pipe import (
    Pipe,
    parse_pipe,
    redact,
    secret_values,
)
from analytics_ingestion.client_pipes.repository import read_pipe_file
from analytics_ingestion.kit.runtime import read_settings, target

MAX_ROWS = 1000
MAX_SECONDS = 600
SAMPLE_ROWS = 5


@dataclass(frozen=True)
class Table:
    """One table a check loaded."""

    name: str
    rows: int
    columns: Mapping[str, str]
    sample: Sequence[Mapping[str, object]]


@dataclass(frozen=True)
class Report:
    commit: str
    dataset: str
    hosts: Sequence[str]
    tables: Sequence[Table]


class CheckFailed(Exception):
    """The load failed; the message has every secret replaced."""


def dataset_name(pipe: str) -> str:
    return f"check_{pipe}"


def _config(pipe: Pipe, values: Mapping[str, str]) -> RESTAPIConfig:
    settings = pipe.rest_api_config(values)
    client = settings["client"]
    if not isinstance(client, dict):
        raise TypeError("client must be a mapping")
    body: dict[str, object] = {
        **settings,
        "client": {
            **cast(dict[str, object], client),
            "session": bound_session(pipe.hosts),
        },
    }
    # parse_pipe admits only keys RESTAPIConfig names; dlt checks their values
    # when it builds the source.
    return cast(RESTAPIConfig, body)


def _value(value: object) -> object:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _tables(pipeline: Pipeline) -> list[Table]:
    info = pipeline.last_trace.last_normalize_info if pipeline.last_trace else None
    counts = info.row_counts if info else {}
    dataset = pipeline.dataset()
    tables: list[Table] = []
    for name in sorted(counts):
        if name.startswith("_dlt"):
            continue
        columns = {
            column: str(hints.get("data_type", "unknown"))
            for column, hints in pipeline.default_schema.get_table_columns(name).items()
        }
        relation = dataset.table(name).limit(SAMPLE_ROWS)
        heading = list(relation.columns)
        rows: list[tuple[object, ...]] = relation.fetchall()
        sample = [
            {column: _value(cell) for column, cell in zip(heading, row, strict=True)}
            for row in rows
        ]
        tables.append(Table(name, counts[name], columns, sample))
    return tables


def check_pipe(env: Mapping[str, str], ref: str, name: str) -> Report:
    """Check pipe ``name`` as of ``ref``; raise ``CheckFailed`` when it can't load."""
    found = read_pipe_file(env, ref, name)
    pipe = parse_pipe(name, found.text)
    secrets = secret_values(pipe, read_settings(env, name))
    source = rest_api_source(_config(pipe, secrets), name=name)
    for resource in source.resources.values():
        _ = resource.add_limit(
            max_items=MAX_ROWS, max_time=MAX_SECONDS, count_rows=True
        )
        resource.apply_hints(write_disposition="replace")
    where = target(env, name)
    pipeline = where.pipeline(
        f"check_{name}_{uuid.uuid4().hex[:12]}", dataset_name(name)
    )
    try:
        _ = pipeline.run(source)
        return Report(
            found.commit, dataset_name(name), sorted(pipe.hosts), _tables(pipeline)
        )
    except PipelineStepFailed as error:
        message = redact(str(error), list(secrets.values()))
        raise CheckFailed(message) from None
    finally:
        shutil.rmtree(pipeline.working_dir, ignore_errors=True)
