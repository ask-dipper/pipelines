"""Load a little of a client's pipe into a scratch dataset, and say what came.

``check_pipe`` reads the pipe at a commit, fills its sign-in from the pipe's
settings file, and loads at most ``MAX_ROWS`` rows from each resource within
``MAX_SECONDS`` into the dataset ``check_<pipe>``, replacing what an earlier
check left there. Every request goes only to the pipe's hosts. It never
touches the pipe's own dataset or state: each check is a new dlt pipeline that
starts with no state and is dropped afterwards.

The report names the commit and dataset and, for each table that loaded, its
row count, the columns and types dlt found, and up to ``SAMPLE_ROWS`` rows, so
a tool such as Dipper can show a preview and draft staging. Sample values are
scrubbed of pipe credentials but may still hold personal data. The tool
decides who sees them.

``drop_check`` deletes ``check_<pipe>`` (ADR 0061). On the local target it
lives in the pipe's own DuckDB file, beside the pipe's raw dataset.
"""

import shutil
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client_pipes.code_run import Limits
from analytics_ingestion.client_pipes.failure import RunFailed, explain
from analytics_ingestion.client_pipes.pipe import parse_pipe
from analytics_ingestion.client_pipes.repository import read_pipe_file
from analytics_ingestion.client_pipes.source import pipe_source, read_secrets
from analytics_ingestion.kit.drop import drop_dataset
from analytics_ingestion.kit.redaction import redact, redact_bytes
from analytics_ingestion.kit.runtime import target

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


class CheckFailed(RunFailed):
    """The check's load failed; the reason has every secret replaced."""


def dataset_name(pipe: str) -> str:
    return f"check_{pipe}"


def _value(value: object, hidden: Sequence[str]) -> object:
    """Only the report leaves ingestion. Keep the stored source data intact."""
    if value is None or isinstance(value, int | float | bool):
        return "***" if value is not None and str(value) in hidden else value
    if isinstance(value, bytes):
        return str(redact_bytes(value, hidden))
    return redact(str(value), hidden)


def _tables(pipeline: Pipeline, hidden: Sequence[str]) -> list[Table]:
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
            {
                column: _value(cell, hidden)
                for column, cell in zip(heading, row, strict=True)
            }
            for row in rows
        ]
        tables.append(Table(name, counts[name], columns, sample))
    return tables


def check_pipe(env: Mapping[str, str], ref: str, name: str) -> Report:
    """Check pipe ``name`` as of ``ref``; raise ``CheckFailed`` when it can't load."""
    found = read_pipe_file(env, ref, name)
    pipe = parse_pipe(name, found.text, found.python)
    secrets = read_secrets(env, pipe)
    hidden = pipe.private_values(secrets)
    source = pipe_source(pipe, secrets, Limits(seconds=MAX_SECONDS))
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
            found.commit,
            dataset_name(name),
            sorted(pipe.hosts),
            _tables(pipeline, hidden),
        )
    except PipelineStepFailed as error:
        raise CheckFailed(explain(error, hidden)) from None
    finally:
        shutil.rmtree(pipeline.working_dir, ignore_errors=True)


def drop_check(env: Mapping[str, str], name: str) -> bool:
    """Drop pipe ``name``'s scratch dataset; False when there was none."""
    destination = target(env, name).existing()
    if destination is None:
        return False
    return drop_dataset(destination, dataset_name(name))
