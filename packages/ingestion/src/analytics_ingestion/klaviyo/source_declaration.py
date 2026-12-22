"""Klaviyo connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.reads import Reads, prunes
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    SourceDeclaration,
    named_columns,
)

SETTINGS = SettingsFile(
    "klaviyo",
    ("a.klaviyo.com",),
    (
        Field(
            "api_key",
            "Private API key",
            "A private API key with read access, from Settings > API keys.",
            pattern=r"pk_.+",
            rule="a private API key (pk_...)",
        ),
        Field(
            "conversion_metric_id",
            "Conversion metric ID",
            "The metric campaign and flow reports count as a conversion, and "
            "whose events' profiles load. Leave it out to use the account's one "
            "metric named Placed Order.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+",
            rule="a Klaviyo metric id",
        ),
        Field(
            "included_metric_ids",
            "Included metric IDs",
            "Metrics whose events are loaded, comma-separated. Cannot be combined "
            "with excluded_metric_ids. Leave both out to load every event.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo metric ids separated by commas",
        ),
        Field(
            "excluded_metric_ids",
            "Excluded metric IDs",
            "Metrics whose events are not loaded, comma-separated, such as a "
            "bulk sync. Cannot be combined with included_metric_ids. Leave both "
            "out to load every event.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo metric ids separated by commas",
        ),
        Field(
            "excluded_list_ids",
            "Excluded list IDs",
            "Lists whose members are not loaded, comma-separated, such as a "
            "list of every subscriber. The lists themselves still load. "
            "Leave it out to load every list's members.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo list ids separated by commas",
        ),
        Field(
            "profile_readers",
            "Profile ID readers",
            "One (default) or two concurrent readers for a full profile ID snapshot. "
            "Both scans must meet before the snapshot can be used for deletion checks.",
            secret=False,
            required=False,
            pattern=r"[12]",
            rule="1 or 2",
        ),
        Field(
            "event_readers",
            "Event readers",
            "One (default), two or three concurrent readers for larger event windows. "
            "Does not change the time range, the selected metrics or the "
            "number of writers.",
            secret=False,
            required=False,
            pattern=r"[123]",
            rule="1, 2 or 3",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.klaviyo import source as klaviyo

    return {table.name: named_columns(table.columns) for table in klaviyo.TABLES}


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.klaviyo.source import KLAVIYO

    return KLAVIYO


SOURCE = SourceDeclaration(
    name="klaviyo",
    connector="klaviyo",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    days_per_run=1,
    max_runtime=timedelta(hours=4),
    incremental=True,
    reads=(Reads(frozenset({"segment_members"}), "weekly"), Reads(prunes, "weekly")),
    rows="Klaviyo events",
)
