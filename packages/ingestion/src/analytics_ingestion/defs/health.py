import os
from pathlib import Path

from dagster import (
    job,  # pyright: ignore[reportUnknownVariableType]  # Dagster's job and sensor builders return partially unknown types.
    op,
)


@op
def check_process() -> None:
    if os.getuid() == 0:
        raise RuntimeError("Pipeline runs must use a non-root user")
    if not Path.cwd().name.startswith("analytics-run-"):
        raise RuntimeError("Pipeline runs need an isolated working directory")
    if Path("/var/run/docker.sock").exists():
        raise RuntimeError("Pipeline runs must not receive the Docker socket")


@job
def scaffold_check() -> None:
    """Exercise run launching without reading or writing business data."""
    check_process()
