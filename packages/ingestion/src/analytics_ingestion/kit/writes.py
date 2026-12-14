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

import json
import os
import re
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.resolve import inject_section
from dlt.common.configuration.specs import ConfigSectionContext
from dlt.common.pipeline import LoadInfo
from dlt.load.configuration import LoaderConfiguration
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.parse import json_object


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

    dlt deletes the extract recursively, so any subset can survive. Move
    the verified duplicate out of dlt's queue first. A second interruption
    leaves the normalized package pending and the same cleanup to finish.
    """
    root = Path(pipeline.working_dir).resolve()
    for load_id in pipeline.list_normalized_load_packages():
        extracted = root / "normalize" / "extracted" / load_id
        retired = root / "normalize" / f".retired-{load_id}"
        copies = [p for p in (extracted, retired) if p.exists() or p.is_symlink()]
        if not copies:
            continue
        if (
            len(copies) != 1
            or not re.fullmatch(r"[0-9]+\.[0-9]+", load_id)
            or copies[0].resolve() != copies[0]
            or not _published(pipeline, root / "load" / "normalized" / load_id)
            or not _extract_layout(copies[0], partial=True)
        ):
            raise ValueError(
                "Cannot verify duplicate dlt package; both copies retained"
            )
        if copies[0] == extracted:
            _ = extracted.rename(retired)
        shutil.rmtree(retired)

    # dlt also removes a jobless merge directly, with no normalized copy.
    for load_id in pipeline.list_extracted_load_packages():
        _finish_empty_deletion(root, load_id)


def _finish_empty_deletion(root: Path, load_id: str) -> None:
    """Leave readable packages to dlt. Only finish deleting a jobless remnant."""
    package = root / "normalize" / "extracted" / load_id
    jobs = package / "new_jobs"
    load = root / "load"
    if (package / "schema.json").is_file() and jobs.is_dir():
        return
    if (
        not re.fullmatch(r"[0-9]+\.[0-9]+", load_id)
        or package.resolve() != package
        or not _extract_layout(package, partial=True)
        or (jobs.exists() and not _empty_dir(jobs))
        or any((load / stage / load_id).exists() for stage in ("new", "loaded"))
        or not _empty_state(package / "load_package_state.json")
    ):
        raise ValueError("Cannot verify empty dlt package; extract retained")
    # Deleting any further subset still passes the same check on restart.
    shutil.rmtree(package)


def _empty_state(path: Path) -> bool:
    """Only dlt's initial metadata, not e.g. a drop or truncate command."""
    if not path.exists():
        return True
    state = json_object(cast(object, json.loads(path.read_bytes())))
    return state is not None and state.keys() == {
        "_state_version",
        "_state_engine_version",
        "_version_hash",
        "created_at",
    }


def _published(pipeline: Pipeline, package: Path) -> bool:
    """Require the published, not-yet-loaded output of normalization."""
    if (
        package.resolve() != package
        or any(item.is_symlink() for item in package.rglob("*"))
        or not (package / "load_package_state.json").is_file()
        or not (package / "schema_updates.json").is_file()
        or not all(_empty_dir(package / name) for name in _EMPTY_DIRS)
    ):
        return False
    info = pipeline.get_load_package_info(package.name)
    return (
        info.state == "normalized"
        and Path(info.package_path) == package
        and bool(info.jobs.get("new_jobs"))
    )


def _discard_unpublished_extracts(root: Path) -> None:
    """Only while holding the pipeline exclusively, before any new extract.

    dlt 1.31 ExtractStorage writes under uniq_id(8), then atomically moves
    each complete package into normalize/extracted. No pending or failed
    load lives under the random id. Refuse to traverse links or other layouts.
    """
    if root.is_symlink() or not root.is_dir():
        return
    for scratch in list(root.iterdir()):
        name = scratch.name.removeprefix(".retired-")
        if not re.fullmatch("[0-9a-f]{16}", name):
            continue
        retired = root / f".retired-{name}"
        if not _scratch_layout(scratch, partial=scratch == retired):
            continue
        if scratch != retired:
            if retired.exists() or retired.is_symlink():
                continue
            _ = scratch.rename(retired)
        shutil.rmtree(retired)


def _scratch_layout(scratch: Path, *, partial: bool) -> bool:
    if scratch.is_symlink() or not scratch.is_dir():
        return False
    entries = list(scratch.iterdir())
    # FileStorage.save_atomic stages schema.json beside the packages.
    # A hex file alone is not evidence of an extract before retirement.
    temps = [
        item
        for item in entries
        if re.fullmatch("[0-9a-f]{16}", item.name)
        and not item.is_symlink()
        and item.is_file()
    ]
    if len(temps) > 1 or (temps and len(entries) == 1 and not partial):
        return False
    return all(
        re.fullmatch(r"[0-9]+\.[0-9]+", item.name)
        and _extract_layout(item, partial=partial)
        for item in entries
        if item not in temps
    )


_EMPTY_DIRS = {
    "started_jobs",
    "completed_jobs",
    "failed_jobs",
    ".exceptions",
    ".pending_transitions",
}


def _empty_dir(path: Path) -> bool:
    return path.is_dir() and not any(path.iterdir())


def _extract_layout(package: Path, *, partial: bool) -> bool:
    if package.is_symlink() or not package.is_dir():
        return False
    entries = {item.name: item for item in package.iterdir()}
    required = _EMPTY_DIRS | {"new_jobs", "load_package_state.json"}
    if not partial and not required.issubset(entries):
        return False
    return all(
        not item.is_symlink() and _extract_entry(item) for item in entries.values()
    )


def _extract_entry(item: Path) -> bool:
    if item.name in _EMPTY_DIRS:
        return _empty_dir(item)
    if item.name in {"load_package_state.json", "schema.json"}:
        return item.is_file()
    if item.name == "new_jobs":
        return item.is_dir() and all(
            not job.is_symlink()
            and job.is_file()
            and re.fullmatch(
                r"[^.]+\.[0-9a-f]{10}\.0\.(typed-jsonl|parquet|model)(\.gz)?", job.name
            )
            for job in item.iterdir()
        )
    if item.name == ".restore":
        return item.is_dir() and all(_snapshot(entry) for entry in item.iterdir())
    return False


def _snapshot(item: Path) -> bool:
    if item.is_symlink():
        return False
    if item.name == "state.json":
        return item.is_file()
    return (
        item.name == "schemas"
        and item.is_dir()
        and all(
            not schema.is_symlink()
            and schema.is_file()
            and schema.name.endswith(".schema.json")
            for schema in item.iterdir()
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
