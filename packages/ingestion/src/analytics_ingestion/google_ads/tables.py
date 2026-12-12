"""What Google Ads tables this source loads: each one's GAQL resource,
fields and key, and the manifest ``kit.windowed`` reads (ADR 0058).

The snapshot tables in ``ENTITIES`` are read in full; the daily reports in
``REPORTS`` are windowed on ``date``, GAQL ``segments.date``. Every field is
kept as source text; ``source`` says why.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from dlt.common.schema.typing import TTableSchemaColumns

from analytics_ingestion.kit.schema import text_columns
from analytics_ingestion.kit.windowed import Table

WINDOW_FIELD = "date"

# Column -> (GAQL field, description); a column is the field's loaded name.
Fields = dict[str, tuple[str, str]]


@dataclass(frozen=True)
class Query:
    """One table's GAQL resource and fields, and its key columns."""

    resource: str
    fields: Fields
    key: tuple[str, ...]
    description: str
    # Key columns Google may omit (such as unattributed Shopping rows) default
    # to this text so merge keeps the row instead of failing the load.
    key_defaults: Mapping[str, str] = field(default_factory=dict[str, str])


ENTITIES: dict[str, Query] = {
    "customer": Query(
        "customer",
        {
            "customer_id": ("customer.id", "Google Ads account identity; merge key."),
            "descriptive_name": ("customer.descriptive_name", "Account name."),
            "currency_code": (
                "customer.currency_code",
                "Account currency of every cost and micros amount.",
            ),
            "time_zone": (
                "customer.time_zone",
                "Account time zone, which defines every report date.",
            ),
            "status": ("customer.status", "Account status, such as ENABLED."),
            "manager": (
                "customer.manager",
                "Whether the account is a manager account.",
            ),
            "test_account": ("customer.test_account", "Whether it is a test account."),
        },
        ("customer_id",),
        "The Google Ads account, read in full by each load.",
    ),
    "campaigns": Query(
        "campaign",
        {
            "campaign_id": ("campaign.id", "Google Ads campaign identity; merge key."),
            "campaign_name": ("campaign.name", "Campaign name at extraction."),
            "status": (
                "campaign.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "serving_status": (
                "campaign.serving_status",
                "Whether the campaign serves.",
            ),
            "primary_status": (
                "campaign.primary_status",
                "Google's overall delivery status for the campaign.",
            ),
            "advertising_channel_type": (
                "campaign.advertising_channel_type",
                "Campaign type, such as SEARCH, SHOPPING or PERFORMANCE_MAX.",
            ),
            "advertising_channel_sub_type": (
                "campaign.advertising_channel_sub_type",
                "Campaign subtype, refining the channel type.",
            ),
            "bidding_strategy_type": (
                "campaign.bidding_strategy_type",
                "Bidding strategy, such as MAXIMIZE_CONVERSION_VALUE.",
            ),
            "start_date_time": (
                "campaign.start_date_time",
                "Campaign start, in the account time zone, as source text.",
            ),
            "end_date_time": (
                "campaign.end_date_time",
                "Campaign end, in the account time zone, as source text.",
            ),
            "budget_amount_micros": (
                "campaign_budget.amount_micros",
                "Budget per budget period in millionths of the account currency.",
            ),
        },
        ("campaign_id",),
        "Google Ads campaigns, including removed ones, read in full by each load.",
    ),
    "ad_groups": Query(
        "ad_group",
        {
            "ad_group_id": ("ad_group.id", "Google Ads ad group identity; merge key."),
            "campaign_id": ("campaign.id", "Campaign that contains the ad group."),
            "ad_group_name": ("ad_group.name", "Ad group name at extraction."),
            "status": (
                "ad_group.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "type": ("ad_group.type", "Ad group type, such as SEARCH_STANDARD."),
            "cpc_bid_micros": (
                "ad_group.cpc_bid_micros",
                "Maximum cost per click in millionths of the account currency.",
            ),
        },
        ("ad_group_id",),
        "Google Ads ad groups, including removed ones, read in full by each load.",
    ),
    "ads": Query(
        "ad_group_ad",
        {
            "ad_group_id": ("ad_group.id", "Ad group that contains the ad; merge key."),
            "ad_id": (
                "ad_group_ad.ad.id",
                "Google Ads ad identity, unique within its ad group; merge key.",
            ),
            "campaign_id": ("campaign.id", "Campaign that contains the ad."),
            "ad_name": (
                "ad_group_ad.ad.name",
                "Ad name, which only some ad types have.",
            ),
            "ad_type": (
                "ad_group_ad.ad.type",
                "Ad type, such as RESPONSIVE_SEARCH_AD.",
            ),
            "status": (
                "ad_group_ad.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "approval_status": (
                "ad_group_ad.policy_summary.approval_status",
                "Policy approval status, such as APPROVED or DISAPPROVED.",
            ),
            "final_urls": (
                "ad_group_ad.ad.final_urls",
                "Landing page URLs, as a JSON list.",
            ),
        },
        ("ad_group_id", "ad_id"),
        "Google Ads ads, including removed ones, read in full by each load.",
    ),
}

DATE: Fields = {
    "date": ("segments.date", "Report day in the account time zone; merge key."),
}
METRICS: Fields = {
    "impressions": ("metrics.impressions", "Times an ad was shown."),
    "clicks": ("metrics.clicks", "Clicks on an ad."),
    "cost_micros": (
        "metrics.cost_micros",
        "Cost in millionths of the account currency, as source text.",
    ),
    "conversions": (
        "metrics.conversions",
        (
            "Conversions counted for bidding, attributed to the click or view day; "
            "fractional under data-driven attribution."
        ),
    ),
    "conversions_value": (
        "metrics.conversions_value",
        "Value of the conversions column, in the account currency.",
    ),
    "all_conversions": (
        "metrics.all_conversions",
        "All conversions, including those not counted for bidding.",
    ),
    "all_conversions_value": (
        "metrics.all_conversions_value",
        "Value of all conversions, in the account currency.",
    ),
    "view_through_conversions": (
        "metrics.view_through_conversions",
        "Conversions after an ad was shown but not clicked.",
    ),
}


def _report(
    resource: str, keys: Fields, description: str, without: tuple[str, ...] = ()
) -> Query:
    """A daily report of ``resource``: every metric except ``without``."""
    kept = {name: field for name, field in METRICS.items() if name not in without}
    return Query(resource, {**keys, **DATE, **kept}, (*keys, "date"), description)


CAMPAIGN_KEY: Fields = {
    "campaign_id": ("campaign.id", "Campaign of the row; merge key."),
}
AD_KEY: Fields = {
    "ad_group_id": ("ad_group.id", "Ad group of the ad; merge key."),
    "ad_id": ("ad_group_ad.ad.id", "Ad of the row; merge key."),
}
REPORTS: dict[str, Query] = {
    "campaign_daily": _report(
        "campaign",
        CAMPAIGN_KEY,
        "Daily performance by campaign, the only report with all Performance Max "
        "spend.",
    ),
    "ad_daily": _report(
        "ad_group_ad",
        AD_KEY,
        "Daily performance by ad; Performance Max has no ad rows, so it does not "
        "add up to campaign_daily.",
    ),
    "ad_network_daily": _report(
        "ad_group_ad",
        {
            **AD_KEY,
            "ad_network_type": (
                "segments.ad_network_type",
                "Serving network, such as SEARCH or CONTENT; merge key.",
            ),
        },
        "Daily performance by ad and serving network, excluding Performance Max.",
    ),
    "shopping_product_daily": replace(
        _report(
            "shopping_performance_view",
            {
                **CAMPAIGN_KEY,
                "product_item_id": (
                    "segments.product_item_id",
                    "Merchant Center product item ID; merge key.",
                ),
            },
            "Daily Shopping and Performance Max performance by campaign and product.",
            # Google refuses view-through conversions on this view
            # (PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE).
            without=("view_through_conversions",),
        ),
        # Performance Max and unattributed Shopping rows omit product_item_id.
        key_defaults={"product_item_id": ""},
    ),
    "keyword_daily": _report(
        "keyword_view",
        {
            "ad_group_id": ("ad_group.id", "Ad group of the keyword; merge key."),
            "criterion_id": (
                "ad_group_criterion.criterion_id",
                "Keyword criterion ID, unique within its ad group; merge key.",
            ),
            "keyword_text": (
                "ad_group_criterion.keyword.text",
                "Keyword text at extraction.",
            ),
            "match_type": (
                "ad_group_criterion.keyword.match_type",
                "Keyword match type: EXACT, PHRASE or BROAD.",
            ),
        },
        "Daily performance by keyword.",
    ),
    "geo_daily": _report(
        "geographic_view",
        {
            **CAMPAIGN_KEY,
            "country_criterion_id": (
                "geographic_view.country_criterion_id",
                (
                    "Country geo target constant ID, such as 2840 for the United "
                    "States; merge key."
                ),
            ),
            "location_type": (
                "geographic_view.location_type",
                (
                    "Whether the country is where the user was or what they showed "
                    "interest in; merge key."
                ),
            ),
        },
        "Daily performance by campaign and country.",
    ),
}


def columns(table: Query) -> TTableSchemaColumns:
    return text_columns({name: d for name, (_, d) in table.fields.items()}, table.key)


def query(table: Query, where: str = "") -> str:
    selected = ", ".join(field for field, _ in table.fields.values())
    return f"SELECT {selected} FROM {table.resource} {where}".strip()


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    *(Table(name, spec.key, None, spec.description) for name, spec in ENTITIES.items()),
    *(
        Table(name, spec.key, WINDOW_FIELD, spec.description)
        for name, spec in REPORTS.items()
    ),
)

CUSTOMER_COLUMN: TTableSchemaColumns = {
    "customer_id": {
        "data_type": "text",
        "nullable": False,
        "description": "Google Ads account the row belongs to.",
    }
}
