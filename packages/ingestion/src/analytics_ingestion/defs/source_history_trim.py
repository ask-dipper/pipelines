"""Preview or apply a confirmed cut to the history of a supported Shopify source."""

import os
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Literal
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import HISTORY_TRIM_SOURCES
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from dagster._core.execution.backfill import BulkActionsFilter, BulkActionStatus
from dlt.destinations.exceptions import DatabaseException
from dulwich.errors import NotGitRepository
from pydantic import Field

from analytics_ingestion.defs.history_trim_revision import checked_config
from analytics_ingestion.defs.shopify_retention import options_for
from analytics_ingestion.kit.dagster import active_runs, run_setting
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import order_source, report_source
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.history_trim import (
    ConfirmedTrim,
    OrderIds,
    Receipt,
    Trim,
    apply_trim,
    committed_trim,
    preview_trim,
    report_kind,
)

JOB_NAME = "source_history_trim"
OP_NAME = "trim_history"
DBT_JOB = "dbt_history_trim_check"
DBT_OP = "check_history_trim_project"
ACTOR = "dipper/started-by"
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
        description="The supported Shopify source, by its configured name."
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


def resource(source: str) -> str:
    return source.replace("_", "-")


def _source(trim: Trim) -> WindowedSource:
    if trim.source == order_source.SOURCE:
        return order_source.windowed()
    kind = report_kind(trim.source)
    if kind is None:
        raise ValueError("This source does not support a history trim")
    return report_source.windowed(kind)


def _checked_trim(env: Mapping[str, str], ask: TrimConfig) -> tuple[Trim, str]:
    if ask.source not in HISTORY_TRIM_SOURCES:
        raise ValueError("This source does not support a history trim")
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
    active = active_runs(context.instance, tags={EXCLUSIVE_RESOURCE: resource(source)})
    if any(run.run_id != context.run_id for run in active):
        return True
    filters = BulkActionsFilter(statuses=ACTIVE_BACKFILLS)
    for fill in context.instance.get_backfills(filters=filters):
        if fill.job_name == f"{source}_load":
            return True
        if fill.is_asset_backfill and (
            fill.asset_selection is None
            or any(key.path[:2] == ["raw", source] for key in fill.asset_selection)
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
        or found.tags.get(ACTOR) != context.run.tags.get(ACTOR)
    ):
        raise ValueError("Use a successful review run from the same person")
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


def _rows(env: Mapping[str, str], trim: Trim) -> OrderIds | None:
    if trim.source == order_source.SOURCE:
        return order_source.retained_ids(env, trim.instant)
    report_source.verify_shop_zone(env, trim.source, trim.zone)
    return None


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
    trim, revision = _checked_trim(env, ask)
    if not context.run.tags.get(ACTOR) or context.run.tags.get(
        EXCLUSIVE_RESOURCE
    ) != resource(trim.source):
        raise ValueError(
            "History trim needs the actor and the source's exclusive-resource tag"
        )
    if _busy(context, trim.source):
        raise ValueError(
            "Wait for this source's queued loads or active backfills to finish"
        )
    pipeline = _source(trim).pipeline(env)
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
        counts = (
            receipt.counts
            if receipt
            else preview_trim(pipeline, trim, _rows(env, trim))
        )
        return {
            **metadata,
            "rows": dg.MetadataValue.json(counts),
            **_row_metadata(counts),
            **_receipt_metadata(receipt),
        }
    reviewed, counts = _proof(context, ask)
    _ = checked_config(env, reviewed, trim)
    receipt = apply_trim(
        pipeline,
        trim,
        ConfirmedTrim(counts, context.run_id, revision),
        _rows(env, trim),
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
    except (
        ValueError,
        OSError,
        ShopifyIngestionError,
        DatabaseException,
        NotGitRepository,
    ) as error:
        raise dg.Failure(str(error), allow_retries=False) from None


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[trim_history]),
    description="Preview or apply a reviewed cutoff to one Shopify source's history.",
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        **WORK_LANE,
        "dagster/max_runtime": "3600",
        "dagster/max_retries": "0",
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
