"""Meta Ads connector declarations for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    ScheduleDescriptions,
    SourceDeclaration,
)

API_BUDGET = "meta-ads"

SETTINGS = SettingsFile(
    "meta_ads",
    ("graph.facebook.com",),
    (
        Field(
            "access_token",
            "Access token",
            "A system user's access token with ads_read on the ad account.",
        ),
        Field(
            "ad_account_id",
            "Ad account ID",
            "The ad account to load, such as act_1234.",
            secret=False,
            pattern=r"act_[0-9]+",
            rule="an ad account ID like act_1234",
        ),
    ),
)


def _objects_declared() -> Declared:
    from analytics_ingestion.meta_ads import fields as meta_fields

    return {
        "ad_accounts": columns(meta_fields.ACCOUNT, ("id",)),
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _, _) in meta_fields.OBJECTS.items()
        },
        **{
            table: columns(meta_fields.listed_fields(name), ("id",))
            for table, (_, name) in meta_fields.LISTED.items()
        },
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _) in meta_fields.ASSETS.items()
        },
    }


def _insights_declared() -> Declared:
    from analytics_ingestion.meta_ads import fields as meta_fields
    from analytics_ingestion.meta_ads.actions import ACTION, ACTION_LISTS

    return {
        "ad_insights": columns(meta_fields.INSIGHT, ("ad_id", "date_start")),
        **{
            f"ad_insights__{name}": columns(ACTION, ("action_type",))
            for name in ACTION_LISTS
        },
    }


def _breakdowns_declared() -> Declared:
    from analytics_ingestion.meta_ads import fields as meta_fields
    from analytics_ingestion.meta_ads.actions import ACTION

    return {
        **{
            table: columns(
                meta_fields.breakdown_fields(table),
                ("ad_id", "date_start", *meta_fields.BREAKDOWNS[table][0]),
            )
            for table in meta_fields.BREAKDOWN_TABLES
        },
        **{
            f"{table}__{name}": columns(ACTION, ("action_type",))
            for table in meta_fields.BREAKDOWN_TABLES
            for name in meta_fields.BREAKDOWN_ACTIONS
        },
    }


def _hourly_declared() -> Declared:
    from analytics_ingestion.meta_ads import fields as meta_fields

    return {
        table: columns(
            meta_fields.breakdown_fields(table),
            ("ad_id", "date_start", *meta_fields.BREAKDOWNS[table][0]),
        )
        for table in meta_fields.HOURLY_TABLES
    }


def _objects_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.meta_ads.source import META_ADS_OBJECTS

    return META_ADS_OBJECTS


def _insights_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.meta_ads.source import META_ADS_INSIGHTS

    return META_ADS_INSIGHTS


def _breakdowns_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.meta_ads.source import META_ADS_BREAKDOWNS

    return META_ADS_BREAKDOWNS


def _hourly_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.meta_ads.source import META_ADS_HOURLY

    return META_ADS_HOURLY


SOURCES: tuple[SourceDeclaration, ...] = (
    SourceDeclaration(
        name="meta_ads_objects",
        connector="meta_ads",
        settings=SETTINGS,
        loader=_objects_loader,
        declared_columns=_objects_declared,
        rerun_days=2,
        days_per_run=14,
        max_runtime=timedelta(hours=2),
        incremental=True,
        api_budget=API_BUDGET,
        schedule_descriptions=ScheduleDescriptions(
            narrow_refresh="Incrementally load today's updated Meta ad objects.",
            refresh=(
                "Reload Meta account settings and reread the last 2 days of ad objects."
            ),
            daily_audit=(
                "Reload Meta account settings and reread the last 2 days of ad "
                "objects once a day."
            ),
        ),
    ),
    SourceDeclaration(
        name="meta_ads_insights",
        connector="meta_ads",
        settings=SETTINGS,
        loader=_insights_loader,
        declared_columns=_insights_declared,
        rerun_days=7,
        days_per_run=7,
        max_runtime=timedelta(hours=2),
        api_budget=API_BUDGET,
        schedule_descriptions=ScheduleDescriptions(
            narrow_refresh="Read today's Meta ad insights.",
            refresh="Reread the last 7 days of Meta ad insights.",
            daily_audit="Reread the last 7 days of Meta ad insights once a day.",
        ),
    ),
    SourceDeclaration(
        name="meta_ads_breakdowns",
        connector="meta_ads",
        settings=SETTINGS,
        loader=_breakdowns_loader,
        declared_columns=_breakdowns_declared,
        rerun_days=7,
        days_per_run=2,
        max_runtime=timedelta(hours=2),
        api_budget=API_BUDGET,
        schedule_descriptions=ScheduleDescriptions(
            refresh="Reread the last 7 days of Meta ad breakdowns.",
        ),
    ),
    SourceDeclaration(
        name="meta_ads_hourly",
        connector="meta_ads",
        settings=SETTINGS,
        loader=_hourly_loader,
        declared_columns=_hourly_declared,
        rerun_days=2,
        days_per_run=2,
        max_runtime=timedelta(hours=2),
        api_budget=API_BUDGET,
        schedule_descriptions=ScheduleDescriptions(
            narrow_refresh="Read today's Meta hourly ad insights.",
            refresh="Reread the last 2 days of Meta hourly ad insights.",
            daily_audit="Reread the last 2 days of Meta hourly ad insights once a day.",
        ),
    ),
)
