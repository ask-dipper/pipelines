"""Snapshot mode: every complete read is kept, with count evidence.

Rows load into ``<table>`` and one evidence row per capture into
``<table>_captures``, in one load package. Consumers must join evidence and rows
to successful ``_dlt_loads`` entries; visibility alone is not completion.
"""

from collections.abc import Iterable, Iterator
from datetime import UTC, datetime

from dlt.common.schema.typing import TTableSchemaColumns

from analytics_ingestion.kit.capture import CaptureResult, Table, capture
from analytics_ingestion.kit.writes import Writes

METADATA: TTableSchemaColumns = {
    "_capture_id": {
        "data_type": "text",
        "nullable": False,
        "description": "Extraction attempt identity shared by rows and evidence.",
    },
    "_row_number": {
        "data_type": "bigint",
        "nullable": False,
        "description": "One-based position in this capture, not a business key.",
    },
}
EVIDENCE: TTableSchemaColumns = {
    "capture_id": {
        "data_type": "text",
        "nullable": False,
        "description": "Unique identity of the extraction attempt.",
    },
    "captured_at": {
        "data_type": "timestamp",
        "nullable": False,
        "description": "UTC start of result extraction, not source freshness.",
    },
    "observed_at": {
        "data_type": "timestamp",
        "nullable": False,
        "description": "UTC time the source read started, not source freshness.",
    },
    "source_relation": {
        "data_type": "text",
        "nullable": False,
        "description": "Explicit BigQuery project, dataset and table read.",
    },
    "row_count": {
        "data_type": "bigint",
        "nullable": False,
        "description": "Rows read in this capture, including zero.",
    },
}


def captures_table(table: str) -> str:
    return f"{table}_captures"


def capture_snapshot(
    writes: Writes,
    *,
    table: str,
    source_relation: str,
    observed_at: datetime,
    columns: TTableSchemaColumns,
    rows: Iterable[dict[str, object]],
) -> CaptureResult:
    """Retain a new observation; pending-package retries keep their original ID.

    Callers serialize this pipeline. An interrupted read is not published;
    dlt retains normalized load packages for recovery, not source checkpoints.
    """
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must include a time zone")
    if any(name.startswith("_") for name in columns):
        raise ValueError(f"{table} source column conflicts with reserved metadata")

    def numbered() -> Iterator[dict[str, object]]:
        for number, row in enumerate(rows, start=1):
            if any(name.startswith("_") for name in row):
                raise ValueError(f"{table} row conflicts with reserved metadata")
            yield {**row, "_row_number": number}

    return capture(
        writes,
        resource=f"{table}_capture",
        rows_table=Table(
            table,
            f"Source rows of {source_relation}, kept for every complete capture.",
            {**columns, **METADATA},
        ),
        rows=numbered(),
        evidence_table=Table(
            captures_table(table),
            f"Capture counts for {table}; complete only after dlt load success.",
            EVIDENCE,
        ),
        evidence={
            "captured_at": datetime.now(UTC),
            "observed_at": observed_at,
            "source_relation": source_relation,
        },
    )
