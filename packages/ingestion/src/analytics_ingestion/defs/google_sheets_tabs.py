"""List a spreadsheet's tabs (ADR 0068).

client.yaml names a Google Sheets tab by its ID, which a person rarely
knows. A tool that helps them list one, such as Dipper, starts
``google_sheets_tabs`` with a ``connection``'s name and a
``spreadsheet_id``. The run asks Google for that spreadsheet's tabs with the
connection's key, ``google_sheets_<connection>.json``, and reports each
tab's ID and title as run metadata, which Dagster's API returns. It reads no
cells, and loads and changes nothing. It is defined whether or not
client.yaml lists the connection, so a connection's first tab can be found
before it is on.
"""

import os
import re
from dataclasses import asdict

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, startable_tags
from google.auth.exceptions import GoogleAuthError
from pydantic import Field

from analytics_ingestion.google_sheets import source as sheets
from analytics_ingestion.google_sheets.source_declaration import (
    SETTINGS as GOOGLE_SHEETS,
)

JOB_NAME = "google_sheets_tabs"
MAX_SECONDS = 120
METADATA = ("connection", "spreadsheet_id", "tabs")
CONNECTION = re.compile(r"[a-z][a-z0-9_]{0,79}")
SPREADSHEET = re.compile(r"[A-Za-z0-9_-]+")


class SheetTabsConfig(dg.Config):
    """Which spreadsheet to list the tabs of, and whose key reads it."""

    connection: str = Field(
        description=(
            "The Google Sheets connection whose service account reads the "
            "spreadsheet: the name under sources.google_sheets."
        )
    )
    spreadsheet_id: str = Field(
        description=(
            "The spreadsheet's ID: the part of its URL between /d/ and the next slash."
        )
    )


def token(connection: str) -> str:
    file = GOOGLE_SHEETS.connection(connection)
    try:
        return sheets.access_token(os.environ, file)
    except (ValueError, GoogleAuthError) as error:
        raise dg.Failure(
            f"Google Sheets has no working service-account key in "
            f"{file.name}.json: {error}"
        ) from None


@dg.op(
    description="Ask Google for a spreadsheet's tabs: each tab's ID and title.",
    out=dg.Out(dg.Nothing),
)
def list_tabs(
    context: dg.OpExecutionContext, config: SheetTabsConfig
) -> dg.Output[None]:
    connection = config.connection.strip()
    if not CONNECTION.fullmatch(connection):
        raise dg.Failure(f"{connection} is not a connection name")
    spreadsheet = config.spreadsheet_id.strip()
    if not SPREADSHEET.fullmatch(spreadsheet):
        raise dg.Failure(f"{spreadsheet} is not a spreadsheet ID")
    try:
        tabs = sheets.tabs_of(token(connection), spreadsheet)
    except ValueError as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Spreadsheet %s has %d tabs", spreadsheet, len(tabs))
    return dg.Output(
        None,
        metadata={
            "connection": dg.MetadataValue.text(connection),
            "spreadsheet_id": dg.MetadataValue.text(spreadsheet),
            "tabs": dg.MetadataValue.json([asdict(tab) for tab in tabs]),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[list_tabs]),
    description=(
        "List a Google spreadsheet's tabs: each tab's ID, which client.yaml "
        "names a tab by, and its title. Reads no cells, and loads and changes "
        "nothing. Reads with the key of the connection it is given, and "
        "fails when google_sheets_<connection>.json holds no working key or "
        "the spreadsheet is not shared with its service account."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("lookup"),
        **CHECK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
