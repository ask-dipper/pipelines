"""Klaviyo's campaign and flow performance reports.

Both reports count conversions of one metric: ``conversion_metric_id`` in
``klaviyo.json``, or else the account's one metric named Placed Order. An
account with none, or several, fails the run and names the setting.

* ``campaign_values`` is the campaign values report over Klaviyo's
  ``last_365_days`` timeframe, read by every sweep: one row per campaign
  message and channel, merged on them, so a campaign's figures settle as its
  conversions come in. A campaign older than a year keeps the last figures
  read.
* ``flow_daily`` is the flow series report by day for the days a windowed
  run reads (``klaviyo.activity``): one row per flow message, channel and
  day, merged on them.

Klaviyo reads report timeframes in the account's time zone, ignoring any
offset, so the days are the account's calendar days. Both reports allow 2
requests a minute and 225 a day; dlt's session waits out a rate limit.
"""

from collections.abc import Iterator, Mapping
from datetime import date, datetime
from typing import cast

from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.klaviyo.api import (
    BASE_URL,
    HEADERS,
    Settings,
    Table,
    auth,
    client,
    items,
    resource_object,
    several,
)

CONVERSION_METRIC = "Placed Order"
# Counts only; rates follow from them.
STATISTICS: tuple[tuple[str, str], ...] = (
    ("recipients", "Recipients the message was sent to."),
    ("delivered", "Messages delivered."),
    ("bounced", "Messages that bounced."),
    ("failed", "Messages that failed to send."),
    ("opens", "Opens, counting repeats."),
    ("opens_unique", "Recipients who opened."),
    ("clicks", "Clicks, counting repeats."),
    ("clicks_unique", "Recipients who clicked."),
    ("conversions", "Conversion events attributed to the message."),
    ("conversion_uniques", "Recipients with an attributed conversion."),
    (
        "conversion_value",
        "Value of attributed conversions, in the account's currency.",
    ),
    ("unsubscribes", "Unsubscribes, counting repeats."),
    ("unsubscribe_uniques", "Recipients who unsubscribed."),
    ("spam_complaints", "Spam complaints."),
)
_STATISTIC_COLUMNS: list[TColumnSchema] = [
    {"name": name, "data_type": "double", "description": description}
    for name, description in STATISTICS
]
_CHANNEL: TColumnSchema = {
    "name": "send_channel",
    "data_type": "text",
    "nullable": False,
    "primary_key": True,
    "description": "Channel: email, sms, push-notification or whatsapp.",
}


def _key(name: str, description: str) -> TColumnSchema:
    return {
        "name": name,
        "data_type": "text",
        "nullable": False,
        "primary_key": True,
        "description": description,
    }


CAMPAIGN_VALUES = Table(
    "campaign_values",
    (
        _key("campaign_id", "Campaign the message belongs to."),
        _key("campaign_message_id", "Campaign message the figures describe."),
        _CHANNEL,
        *_STATISTIC_COLUMNS,
        {
            "name": "_seen_at",
            "data_type": "timestamp",
            "nullable": False,
            "description": "Start of the last sweep that read the message's figures.",
        },
    ),
    ("campaign_id", "campaign_message_id", "send_channel"),
    "Campaign performance over the last 365 days, per message and channel.",
)
FLOW_DAILY = Table(
    "flow_daily",
    (
        _key("flow_id", "Flow the message belongs to."),
        _key("flow_message_id", "Flow message the figures describe."),
        _CHANNEL,
        {
            "name": "day",
            "data_type": "date",
            "nullable": False,
            "primary_key": True,
            "description": "Calendar day in the Klaviyo account's time zone.",
        },
        *_STATISTIC_COLUMNS,
    ),
    ("flow_id", "flow_message_id", "send_channel", "day"),
    "Flow performance by day, per message and channel.",
)


def conversion_metric(settings: Settings) -> str:
    """The metric id reports count as a conversion."""
    if settings.conversion_metric_id is not None:
        return settings.conversion_metric_id
    metrics = RESTClient(
        base_url=BASE_URL,
        headers=dict(HEADERS),
        auth=auth(settings.api_key),
        paginator=JSONLinkPaginator(next_url_path="links.next"),
        data_selector="data",
    )
    found: list[str] = []
    for page in metrics.paginate("metrics", params={"fields[metric]": "name"}):
        for item in cast(list[object], page):
            record = resource_object(item)
            name = resource_object(record.get("attributes")).get("name")
            identity = record.get("id")
            if name == CONVERSION_METRIC and isinstance(identity, str):
                found.append(identity)
    if len(found) != 1:
        raise ValueError(
            f"Klaviyo has {len(found)} metrics named {CONVERSION_METRIC}; set "
            "conversion_metric_id in klaviyo.json to the one reports should count"
        )
    return found[0]


def _endpoint(
    key: str, path: str, name: str, attributes: Mapping[str, object]
) -> DltResource:
    """A declarative POST of one report; each page is its ``attributes``."""
    config: RESTAPIConfig = {
        "client": client(key),
        "resources": [
            {
                "name": name,
                "endpoint": {
                    "path": path,
                    "method": "POST",
                    "json": {
                        "data": {
                            "type": path.removesuffix("s"),
                            "attributes": dict(attributes),
                        }
                    },
                    "data_selector": "data.attributes",
                },
            }
        ],
    }
    [resource] = rest_api_resources(config)
    return resource


def _statistics(values: Mapping[str, object], index: int | None) -> dict[str, object]:
    row: dict[str, object] = {}
    for name, _ in STATISTICS:
        value = values.get(name)
        if index is not None:
            series = cast(list[object], value) if isinstance(value, list) else []
            value = series[index] if index < len(series) else None
        row[name] = value
    return row


def _results(page: object) -> list[dict[str, object]]:
    results = resource_object(page).get("results")
    if not isinstance(results, list):
        raise ValueError("A Klaviyo report returned no results list")
    return [resource_object(item) for item in cast(list[object], results)]


def campaign_values(key: str, metric: str, seen_at: datetime) -> DltResource:
    """The campaign values report over the last 365 days."""
    endpoint = _endpoint(
        key,
        "campaign-values-reports",
        CAMPAIGN_VALUES.name,
        {
            "statistics": [name for name, _ in STATISTICS],
            "timeframe": {"key": "last_365_days"},
            "conversion_metric_id": metric,
        },
    )

    def rows(page: object) -> Iterator[dict[str, object]]:
        for result in _results(page):
            groupings = resource_object(result.get("groupings"))
            yield {
                "campaign_id": groupings.get("campaign_id"),
                "campaign_message_id": groupings.get("campaign_message_id"),
                "send_channel": groupings.get("send_channel"),
                **_statistics(resource_object(result.get("statistics")), None),
                "_seen_at": seen_at,
            }

    return several(
        CAMPAIGN_VALUES.name,
        (CAMPAIGN_VALUES,),
        lambda: (
            CAMPAIGN_VALUES.mark(row) for row in items(endpoint.add_yield_map(rows))
        ),
    )


def flow_daily(key: str, metric: str, days: tuple[date, date]) -> DltResource:
    """The flow series report by day, ``days`` both included; its rows are
    unmarked, for a resource that writes ``FLOW_DAILY``."""
    start, end = days
    endpoint = _endpoint(
        key,
        "flow-series-reports",
        FLOW_DAILY.name,
        {
            "statistics": [name for name, _ in STATISTICS],
            "timeframe": {
                "start": f"{start.isoformat()}T00:00:00",
                "end": f"{end.isoformat()}T23:59:59",
            },
            "interval": "daily",
            "conversion_metric_id": metric,
        },
    )

    def rows(page: object) -> Iterator[dict[str, object]]:
        found = resource_object(page).get("date_times")
        if not isinstance(found, list):
            raise ValueError("The Klaviyo flow series report returned no date_times")
        moments = [str(moment) for moment in cast(list[object], found)]
        for result in _results(page):
            groupings = resource_object(result.get("groupings"))
            values = resource_object(result.get("statistics"))
            for index, moment in enumerate(moments):
                yield {
                    "flow_id": groupings.get("flow_id"),
                    "flow_message_id": groupings.get("flow_message_id"),
                    "send_channel": groupings.get("send_channel"),
                    "day": date.fromisoformat(moment[:10]),
                    **_statistics(values, index),
                }

    return endpoint.add_yield_map(rows)
