"""Meta Ads connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import Declared, SourceDeclaration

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


def _declared() -> Declared:
    from analytics_ingestion.meta_ads import source as meta_ads
    from analytics_ingestion.meta_ads.actions import ACTION

    return {
        "ad_accounts": columns(meta_ads.ACCOUNT, ("id",)),
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _, _) in meta_ads.OBJECTS.items()
        },
        **{
            table: columns(meta_ads.listed_fields(name), ("id",))
            for table, (_, name) in meta_ads.LISTED.items()
        },
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _) in meta_ads.ASSETS.items()
        },
        "ad_insights": columns(meta_ads.INSIGHT, ("ad_id", "date_start")),
        **{
            f"ad_insights__{name}": columns(ACTION, ("action_type",))
            for name in meta_ads.ACTION_LISTS
        },
        **{
            table: columns(
                meta_ads.breakdown_fields(table), ("ad_id", "date_start", *keys)
            )
            for table, (keys, _, _) in meta_ads.BREAKDOWNS.items()
        },
        **{
            f"{table}__{name}": columns(ACTION, ("action_type",))
            for table, (_, rich, _) in meta_ads.BREAKDOWNS.items()
            if rich
            for name in meta_ads.BREAKDOWN_ACTIONS
        },
    }


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.meta_ads.source import META_ADS

    return META_ADS


SOURCE = SourceDeclaration(
    name="meta_ads",
    connector="meta_ads",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=7,
    max_runtime=timedelta(hours=2),
)
