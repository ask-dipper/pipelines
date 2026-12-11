"""VeraCore connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.reads import Reads
from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import Declared, SourceDeclaration

# One file per connection: veracore_<connection>.json, one VeraCore system.
SETTINGS = SettingsFile(
    "veracore_<connection>",
    ("{host}",),
    (
        Field(
            "host",
            "VeraCore host",
            "The VeraCore system's host name, such as rhu123.veracore.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.veracore\.com",
            rule="<system>.veracore.com",
        ),
        Field(
            "username",
            "Web service user",
            "A VeraCore web service user, from PMA Web Service User Setup.",
            secret=False,
        ),
        Field("password", "Password", "The web service user's password."),
        Field(
            "system_id",
            "OMS system ID",
            "The six-character ID of the OMS the user signs in to.",
            secret=False,
            pattern=r"[A-Za-z0-9]{6}",
            rule="a six-character system ID",
        ),
        Field(
            "inventory_report",
            "Inventory report",
            "The Dynamic Reporting report read for stock balances by "
            "warehouse, when it is not Inventory (By Warehouse).",
            secret=False,
            required=False,
        ),
        Field(
            "backorders_report",
            "Backorders report",
            "The Dynamic Reporting report read for open backorders, when it "
            "is not Backorders Detail.",
            secret=False,
            required=False,
        ),
        Field(
            "receipts_report",
            "Receipts report",
            "The Dynamic Reporting report read for inventory receipts. "
            "Receipts load only when it is set.",
            secret=False,
            required=False,
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.veracore import tables as veracore_tables
    from analytics_ingestion.veracore.report_tables import REPORTS

    return {
        **{name: report.columns() for name, report in REPORTS.items()},
        **{name: table.columns() for name, table in veracore_tables.TABLES.items()},
        **{
            f"{name}__{child}": columns(fields)
            for name, table in veracore_tables.TABLES.items()
            for child, fields in table.nested.items()
        },
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    from analytics_ingestion.veracore.source import source

    assert connection is not None
    return source(connection, config.reporting_time_zone)


SOURCE = SourceDeclaration(
    name="veracore",
    connector="veracore",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    shared_staging=True,
    rerun_days=3,
    incremental=True,
    # Reports are slow, so a refresh faster than daily leaves receipts, like
    # the snapshots, to the daily audit.
    reads=(Reads(frozenset({"receipts"}), "daily"),),
)
