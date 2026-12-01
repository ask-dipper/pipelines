"""List a spreadsheet's tabs (ADR 0067).

client.yaml names a Google Sheets tab by its ID, which a person rarely
knows. A tool that helps them list one, such as Dipper, starts
``google_sheets_tabs`` with a ``spreadsheet_id``. The run asks Google for
that spreadsheet's tabs and reports each tab's ID and title as run metadata,
which Dagster's API returns. It reads no cells, and loads and changes
nothing. It is defined whether or not client.yaml lists Google Sheets, so
the first tab can be found before the source is on.
"""

import os
import re
from dataclasses import asdict

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE
from google.auth.exceptions import GoogleAuthError
from pydantic import Field

from analytics_ingestion.google_sheets import source as sheets

JOB_NAME = "google_sheets_tabs"
MAX_SECONDS = 120
METADATA = ("spreadsheet_id", "tabs")
SPREADSHEET = re.compile(r"[A-Za-z0-9_-]+")


class SheetTabsConfig(dg.Config):
    """Which spreadsheet to list the tabs of."""

    spreadsheet_id: str = Field(
        description=(
            "The spreadsheet's ID: the part of its URL between /d/ and the next slash."
        )
    )


def token() -> str:
    try:
        return sheets.access_token(os.environ)
    except (ValueError, GoogleAuthError) as error:
        raise dg.Failure(
            f"Google Sheets has no working service-account key in "
            f"{sheets.SOURCE}.json: {error}"
        ) from None


@dg.op(
    description="Ask Google for a spreadsheet's tabs: each tab's ID and title.",
    out=dg.Out(dg.Nothing),
)
def list_tabs(
    context: dg.OpExecutionContext, config: SheetTabsConfig
) -> dg.Output[None]:
    spreadsheet = config.spreadsheet_id.strip()
    if not SPREADSHEET.fullmatch(spreadsheet):
        raise dg.Failure(f"{spreadsheet} is not a spreadsheet ID")
    try:
        tabs = sheets.tabs_of(token(), spreadsheet)
    except ValueError as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Spreadsheet %s has %d tabs", spreadsheet, len(tabs))
    return dg.Output(
        None,
        metadata={
            "spreadsheet_id": dg.MetadataValue.text(spreadsheet),
            "tabs": dg.MetadataValue.json([asdict(tab) for tab in tabs]),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[list_tabs]),
    description=(
        "List a Google spreadsheet's tabs: each tab's ID, which client.yaml "
        "names a tab by, and its title. Reads no cells, and loads and changes "
        "nothing. Fails when google_sheets.json holds no working key or the "
        "spreadsheet is not shared with its service account."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        **CHECK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
