"""Load a client's published pipe into its own raw dataset (ADR 0050).

``load_pipe`` reads the pipe as the client repository's latest commit holds
it, which is its published version: a draft lives on a branch of its own and
is never read here. It fills the sign-in from the pipe's settings file and
loads every resource into the dataset ``raw_<pipe>``, sending requests only to
the pipe's hosts. Nothing here keeps or inspects the pipe: each run reads the
file again, so a newly published version loads at the next run.

Unlike a check, a load keeps its dlt state, so a resource with an incremental
cursor resumes where the last run stopped, and each resource writes as its
``write_disposition`` says.
"""

from collections.abc import Mapping

from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.client_pipes.cursor import protect_cursor
from analytics_ingestion.client_pipes.failure import RunFailed, explain
from analytics_ingestion.client_pipes.pipe import parse_pipe
from analytics_ingestion.client_pipes.repository import read_pipe_file
from analytics_ingestion.client_pipes.source import pipe_source, read_secrets
from analytics_ingestion.kit.runtime import target

# The client repository's latest commit: what the client has published.
PUBLISHED = "HEAD"

Metadata = dict[str, str | int | list[str]]


class LoadFailed(RunFailed):
    """The load failed; the reason has every secret replaced."""


def dataset_name(pipe: str) -> str:
    return f"raw_{pipe}"


def load_pipe(env: Mapping[str, str], name: str) -> Metadata:
    """Load published pipe ``name``; raise ``LoadFailed`` when it can't load.

    Returns the commit it read, the dataset, the hosts and how many rows came,
    as run metadata."""
    found = read_pipe_file(env, PUBLISHED, name)
    pipe = parse_pipe(name, found.text, found.python)
    secrets = read_secrets(env, pipe)
    dataset = dataset_name(name)
    # The hosts scope the state: a pipe pointed at other hosts starts over
    # rather than resuming another API's cursor.
    where = target(env, name)
    pipeline = where.pipeline(
        where.pipeline_name(dataset, ",".join(sorted(pipe.hosts))), dataset
    )
    try:
        source = pipe_source(pipe, secrets)
        for resource in source.resources.values():
            protect_cursor(pipeline, resource)
        _ = pipeline.run(source)
    except PipelineStepFailed as error:
        raise LoadFailed(explain(error, pipe.private_values(secrets))) from None
    info = pipeline.last_trace.last_normalize_info if pipeline.last_trace else None
    counts = info.row_counts if info else {}
    tables = {
        table: rows for table, rows in counts.items() if not table.startswith("_dlt")
    }
    return {
        "commit": found.commit,
        "dataset": dataset,
        "hosts": sorted(pipe.hosts),
        "tables": sorted(tables),
        "rows": sum(tables.values()),
    }
