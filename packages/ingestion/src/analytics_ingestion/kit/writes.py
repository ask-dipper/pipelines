"""The one write policy for every dlt pipeline in this package.

Every source load writes through ``open_writes``. It owns:

1. Loader settings. A failed job must never count as loaded, and a package
   must stay retryable, so dlt must run with ``raise_on_failed_jobs=true`` and
   ``auto_abort_on_terminal_error=false``. Then a failed job leaves its package
   pending instead of loaded.
2. Pending packages. dlt's ``run`` loads a pending package and exits without
   extracting the data it was given, so no write may start while one exists.
   A load finishes it first and then reads the source again.
3. Payload files. A loaded package keeps no job files, since several sources
   hold restricted personal data. Failed and pending packages keep theirs,
   so recovery still works.

Callers serialize each pipeline: runs with one exclusive-resource tag, the
steps of a run with ``kit.dagster.load_job``.
"""

import os
import re
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path

from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.resolve import inject_section
from dlt.common.configuration.specs import ConfigSectionContext
from dlt.common.pipeline import LoadInfo
from dlt.load.configuration import LoaderConfiguration
from dlt.pipeline.pipeline import Pipeline


class Writes:
    """Write access to one pipeline under the package write policy."""

    def __init__(self, pipeline: Pipeline) -> None:
        self.pipeline = pipeline

    def run(self, data: object) -> LoadInfo:
        """Load ``data`` in a new package, then remove its payload files."""
        if self.pipeline.has_pending_data:
            raise ValueError(
                f"{self.pipeline.pipeline_name} has a pending load package; "
                "dlt would load it instead of this data"
            )
        info = self.pipeline.run(data)
        info.raise_on_failed_jobs()
        _remove_payload(self.pipeline, info.loads_ids)
        return info


def open_writes(pipeline: Pipeline) -> Writes:
    """Apply the write policy before any source read or write."""
    # Resolve the same loader configuration as dlt. In 1.31.0 the loader's
    # environment configuration can override even an explicit load() argument.
    with inject_section(
        ConfigSectionContext(pipeline_name=pipeline.pipeline_name, sections=("load",))
    ):
        config = resolve_configuration(LoaderConfiguration(), accept_partial=True)
    if not config.raise_on_failed_jobs or config.auto_abort_on_terminal_error:
        raise ValueError(
            "Writing requires dlt raise_on_failed_jobs=true and "
            "auto_abort_on_terminal_error=false for safe completion and recovery"
        )
    _discard_unpublished_extracts(Path(pipeline.working_dir) / "normalize")
    if pipeline.has_pending_data:
        _finish_normalization(pipeline)
        pipeline.normalize()
        info = pipeline.load(raise_on_failed_jobs=True)
        info.raise_on_failed_jobs()
    _remove_payload(pipeline, pipeline.list_completed_load_packages())
    return Writes(pipeline)


def _finish_normalization(pipeline: Pipeline) -> None:
    """Finish dlt 1.31's two-step commit: rename, then remove the extract.

    A kill between the two leaves the same id on both sides. Re-normalizing
    it would try to overwrite the published package. Require dlt to read the
    normalized copy before discarding only its redundant input.
    """
    pending = set(pipeline.list_normalized_load_packages())
    root = Path(pipeline.working_dir).resolve()
    for load_id in pending.intersection(pipeline.list_extracted_load_packages()):
        extracted = root / "normalize" / "extracted" / load_id
        normalized = root / "load" / "normalized" / load_id
        if (
            extracted.resolve() != extracted
            or normalized.resolve() != normalized
            or not _unpublished(extracted)
            or pipeline.get_load_package_info(load_id).state != "normalized"
        ):
            raise ValueError(
                "Cannot verify duplicate dlt package; both copies retained"
            )
        shutil.rmtree(extracted)


def _discard_unpublished_extracts(root: Path) -> None:
    """Only while holding the pipeline exclusively, before any new extract.

    dlt 1.31 ExtractStorage writes under uniq_id(8), then atomically moves
    each complete package into normalize/extracted. No pending or failed
    load lives under the random id. Refuse to traverse links or other layouts.
    """
    if root.is_symlink() or not root.is_dir():
        return
    for scratch in root.iterdir():
        if not re.fullmatch("[0-9a-f]{16}", scratch.name):
            continue
        if scratch.is_symlink() or not scratch.is_dir():
            continue
        entries = list(scratch.iterdir())
        # FileStorage.save_atomic stages schema.json beside the packages.
        # A hex file alone is not evidence of an extract.
        temps = [
            item
            for item in entries
            if re.fullmatch("[0-9a-f]{16}", item.name)
            and not item.is_symlink()
            and item.is_file()
        ]
        if temps and (len(temps) != 1 or len(entries) == 1):
            continue
        if all(_unpublished(item) for item in entries if item not in temps):
            shutil.rmtree(scratch)


def _unpublished(package: Path) -> bool:
    """Require the pinned extract layout, before any job has started."""
    if (
        not re.fullmatch(r"[0-9]+\.[0-9]+", package.name)
        or package.is_symlink()
        or not package.is_dir()
    ):
        return False
    empty = {
        "started_jobs",
        "completed_jobs",
        "failed_jobs",
        ".exceptions",
        ".pending_transitions",
    }
    known = empty | {"new_jobs", "load_package_state.json", "schema.json", ".restore"}
    if any(item.name not in known or item.is_symlink() for item in package.iterdir()):
        return False
    return (
        (package / "load_package_state.json").is_file()
        and (package / "new_jobs").is_dir()
        and all(
            (package / name).is_dir() and not any((package / name).iterdir())
            for name in empty
        )
    )


def row_counts(pipeline: Pipeline) -> Mapping[str, int]:
    """Rows per table that the pipeline's last run normalized."""
    trace = pipeline.last_trace
    normalized = trace.last_normalize_info if trace else None
    return normalized.row_counts if normalized else {}


def _remove_payload(pipeline: Pipeline, load_ids: Sequence[str]) -> None:
    for load_id in load_ids:
        jobs = pipeline.get_load_package_info(load_id).jobs
        if jobs.get("failed_jobs"):
            continue  # dlt keeps every file of a package with a failed job
        for job in jobs.get("completed_jobs", []):
            os.remove(job.file_path)
