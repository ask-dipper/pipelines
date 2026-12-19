"""Preview or apply a confirmed cut to the history of a source whose
declaration supports a history trim (ADR 0065)."""

import os
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Literal
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import raw_target_name
from analytics_client_config.run_tags import WORK_LANE, startable_tags
from dagster._core.execution.backfill import BulkActionsFilter, BulkActionStatus
from dlt.destinations.exceptions import DatabaseException
from dulwich.errors import NotGitRepository
from pydantic import Field

from analytics_ingestion.defs.history_trim_revision import checked_config
from analytics_ingestion.defs.retention import options_for
from analytics_ingestion.kit.dagster import hold, holder, run_setting
from analytics_ingestion.kit.history_trim import (
    ConfirmedTrim,
    HistoryTrim,
    Receipt,
    Trim,
    TrimTimeZoneMismatch,
    apply_trim,
    committed_trim,
    preview_trim,
)
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.raw_assets import source_prefix
from analytics_ingestion.kit.runtime import resource_tag
from analytics_ingestion.kit.windowed import pipeline as windowed_pipeline
from analytics_ingestion.registry import default_registry

JOB_NAME = "source_history_trim"
OP_NAME = "trim_history"
DBT_JOB = "dbt_history_trim_check"
DBT_OP = "check_history_trim_project"
PREVIEW_SECONDS = 15 * 60
METADATA = (
    "source",
    "cutoff",
    "mode",
    "reporting_time_zone",
    "revision",
    "build_revision",
    "rows",
    "receipt_run",
)
ACTIVE_BACKFILLS = [
    BulkActionStatus.REQUESTED,
    BulkActionStatus.CANCELING,
    BulkActionStatus.FAILING,
]


class TrimConfig(dg.Config):
    source: str = Field(
        description="The source, by its configured name, of those that support "
        "a history trim."
    )
    cutoff: str = Field(description="The first day to keep, YYYY-MM-DD.")
    mode: Literal["preview", "apply"] = Field(
        description="Count rows or apply a confirmed preview."
    )
    preview_run_id: str | None = Field(
        default=None, description="The reviewed preview for apply."
    )
    project_check_run_id: str | None = Field(
        default=None, description="The dbt project check for apply."
    )


def trimmable(source: str) -> HistoryTrim:
    """``source``'s history trim support."""
    declaration = default_registry().declarations.get(source)
    if declaration is None or declaration.history_trim is None:
        raise ValueError("This source does not support a history trim")
    return declaration.history_trim()


def _checked_trim(env: Mapping[str, str], ask: TrimConfig) -> tuple[Trim, str]:
    revision, config = checked_config(env)
    options = options_for(config, ask.source)
    cutoff = date.fromisoformat(ask.cutoff)
    zone = ZoneInfo(config.reporting_time_zone)
    if options is None:
        raise ValueError("This source is not on")
    if ask.cutoff != cutoff.isoformat() or cutoff > datetime.now(zone).date():
        raise ValueError("The cutoff must be a YYYY-MM-DD date no later than today")
    if options.retain_from is not None and cutoff < options.retain_from:
        raise ValueError("A history trim cannot lower the retained cutoff")
    return Trim(ask.source, cutoff, zone), revision


def _busy(context: dg.OpExecutionContext, source: str) -> bool:
    """Whether a load of ``source`` waits in the queue or a backfill of it is
    active: either would load after the trim."""
    if holder(context.instance, resource_tag(source), besides=context.run_id):
        return True
    assets = list(source_prefix(source))
    filters = BulkActionsFilter(statuses=ACTIVE_BACKFILLS)
    for fill in context.instance.get_backfills(filters=filters):
        if fill.job_name == f"{raw_target_name(source)}_load":
            return True
        if fill.is_asset_backfill and (
            fill.asset_selection is None
            or any(key.path[: len(assets)] == assets for key in fill.asset_selection)
        ):
            return True
    return False


def _approved_run(
    context: dg.OpExecutionContext, run_id: str | None, job: str
) -> dg.DagsterRun:
    found = context.instance.get_run_by_id(run_id) if run_id else None
    if (
        found is None
        or found.job_name != job
        or found.status != dg.DagsterRunStatus.SUCCESS
    ):
        raise ValueError(f"Use a successful {job} run to review the trim")
    return found


def _review_counts(
    context: dg.OpExecutionContext, preview: dg.DagsterRun
) -> tuple[str, dict[str, int]]:
    events = context.instance.all_logs(preview.run_id, dg.DagsterEventType.STEP_OUTPUT)
    for entry in events:
        event = entry.dagster_event
        if event is None or event.step_key != OP_NAME:
            continue
        if datetime.now(UTC).timestamp() - entry.timestamp > PREVIEW_SECONDS:
            raise ValueError("The preview is older than 15 minutes; preview it again")
        metadata = event.step_output_data.metadata
        rev = metadata.get("revision")
        counts = metadata.get("rows")
        if isinstance(rev, dg.TextMetadataValue) and isinstance(
            counts, dg.JsonMetadataValue
        ):
            return rev.value, _counts(counts.value)
    raise ValueError("The preview did not report reviewed row counts")


def _counts(raw: object) -> dict[str, int]:
    values = json_object(raw)
    if values is None:
        raise ValueError("The preview did not report counts by table")
    checked: dict[str, int] = {}
    for key, value in values.items():
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError("The preview contains invalid row counts")
        checked[key] = value
    return checked


def _proof(
    context: dg.OpExecutionContext, ask: TrimConfig
) -> tuple[str, dict[str, int]]:
    preview = _approved_run(context, ask.preview_run_id, JOB_NAME)
    check = _approved_run(context, ask.project_check_run_id, DBT_JOB)
    if any(
        run_setting(preview, OP_NAME, key) != value
        for key, value in {
            "source": ask.source,
            "cutoff": ask.cutoff,
            "mode": "preview",
        }.items()
    ):
        raise ValueError("The preview does not match the requested source and cutoff")
    reviewed, counts = _review_counts(context, preview)
    if (
        run_setting(check, DBT_OP, "source") != ask.source
        or run_setting(check, DBT_OP, "revision") != reviewed
    ):
        raise ValueError(
            "The dbt project check does not match the reviewed client revision"
        )
    return reviewed, counts


def _receipt_metadata(receipt: Receipt | None) -> dict[str, dg.TextMetadataValue]:
    if receipt is None:
        return {}
    fields = {"receipt_run": dg.MetadataValue.text(receipt.run_id)}
    if receipt.revision is not None:
        fields["build_revision"] = dg.MetadataValue.text(receipt.revision)
    return fields


def _row_metadata(counts: dict[str, int]) -> dict[str, dg.IntMetadataValue]:
    return {
        f"removed:{name}": dg.MetadataValue.int(count) for name, count in counts.items()
    }


def _operate(
    context: dg.OpExecutionContext, env: Mapping[str, str], ask: TrimConfig
) -> Mapping[str, dg.TextMetadataValue | dg.JsonMetadataValue | dg.IntMetadataValue]:
    support = trimmable(ask.source)
    trim, revision = _checked_trim(env, ask)
    hold(context, resource_tag(trim.source), trim.source)
    if _busy(context, trim.source):
        raise ValueError(
            "Wait for this source's queued loads or active backfills to finish"
        )
    pipeline = windowed_pipeline(trim.source, env)
    if pipeline.has_pending_data:
        raise ValueError("A pending dlt package must finish before trimming history")
    metadata = {
        "source": dg.MetadataValue.text(trim.source),
        "cutoff": dg.MetadataValue.text(ask.cutoff),
        "mode": dg.MetadataValue.text(ask.mode),
        "reporting_time_zone": dg.MetadataValue.text(trim.zone.key),
        "revision": dg.MetadataValue.text(revision),
    }
    if ask.mode == "preview":
        receipt = committed_trim(pipeline, trim)
        if receipt is None:
            support.verify_zone(env, trim)
        counts = receipt.counts if receipt else preview_trim(pipeline, trim, support)
        return {
            **metadata,
            "rows": dg.MetadataValue.json(counts),
            **_row_metadata(counts),
            **_receipt_metadata(receipt),
        }
    reviewed, counts = _proof(context, ask)
    _ = checked_config(env, reviewed, trim)
    support.verify_zone(env, trim)
    receipt = apply_trim(
        pipeline, trim, support, ConfirmedTrim(counts, context.run_id, revision)
    )
    return {
        **metadata,
        "rows": dg.MetadataValue.json(receipt.counts),
        **_row_metadata(receipt.counts),
        **_receipt_metadata(receipt),
    }


@dg.op(name=OP_NAME, out=dg.Out(dg.Nothing))
def trim_history(context: dg.OpExecutionContext, config: TrimConfig) -> dg.Output[None]:
    try:
        return dg.Output(None, metadata=_operate(context, os.environ, config))
    except TrimTimeZoneMismatch as error:
        raise dg.Failure(
            str(error),
            metadata={"refusal_kind": "time_zone_mismatch"},
            allow_retries=False,
        ) from None
    # A source's own failures, such as a missing settings file, are
    # RuntimeErrors whose messages name no secret.
    except (
        ValueError,
        OSError,
        RuntimeError,
        DatabaseException,
        NotGitRepository,
    ) as error:
        raise dg.Failure(str(error), allow_retries=False) from None


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[trim_history]),
    description="Preview or apply a reviewed cutoff to one source's history.",
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("maintenance"),
        **WORK_LANE,
        "dagster/max_runtime": "3600",
        "dagster/max_retries": "0",
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
