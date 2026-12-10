"""Klaviyo's campaign and flow performance reports.

Both reports count conversions of one metric: ``conversion_metric_id`` in
``klaviyo.json``, or else the account's one metric named Placed Order. An
account with none, or several, fails the run and names the setting.

* ``campaign_values`` is the campaign values report over Klaviyo's
  ``last_365_days`` timeframe, a snapshot: one row per campaign message and
  channel, replaced by every read, so a campaign's figures settle as its
  conversions come in and a campaign older than a year drops out.
* ``flow_daily`` is the flow series report by day for the account's
  calendar days a window touches: one row per flow message, channel and
  day, merged on them.

Klaviyo reads report timeframes in the account's time zone, ignoring any
offset, so ``account_days`` turns a window into the account's days. Both reports allow 2
requests a minute and 225 a day; dlt's session waits out a rate limit. A
daily series may span 60 days at most, so ``flow_daily`` asks for a longer
span in parts.
"""

from collections.abc import Iterator, Mapping
from datetime import date, datetime, timedelta
from typing import cast

from dlt.common.schema.typing import TColumnSchema
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit.windowed import local_days
from analytics_ingestion.klaviyo.api import (
    Settings,
    Table,
    documents,
    records,
    resource_object,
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
        {"name": "flow_name", "data_type": "text", "description": "Flow name."},
        {
            "name": "flow_message_name",
            "data_type": "text",
            "description": "Flow message name.",
        },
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
    "day",
)


def conversion_metric(client: RESTClient, settings: Settings) -> str:
    """The metric id reports count as a conversion."""
    if settings.conversion_metric_id is not None:
        return settings.conversion_metric_id
    found: list[str] = []
    for document in documents(client, "metrics", {"fields[metric]": "name"}):
        for item in records(document):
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


def _report(
    client: RESTClient, path: str, attributes: Mapping[str, object]
) -> Iterator[dict[str, object]]:
    """Each page of one report: its ``attributes``."""
    body = {"data": {"type": path.removesuffix("s"), "attributes": dict(attributes)}}
    for document in documents(client, path, body=body):
        yield resource_object(resource_object(document.get("data")).get("attributes"))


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


def campaign_values(client: RESTClient, metric: str) -> Iterator[dict[str, object]]:
    """The campaign values report over the last 365 days, as rows of
    ``CAMPAIGN_VALUES``."""
    attributes = {
        "statistics": [name for name, _ in STATISTICS],
        "timeframe": {"key": "last_365_days"},
        "conversion_metric_id": metric,
    }
    for page in _report(client, "campaign-values-reports", attributes):
        for result in _results(page):
            groupings = resource_object(result.get("groupings"))
            yield {
                "campaign_id": groupings.get("campaign_id"),
                "campaign_message_id": groupings.get("campaign_message_id"),
                "send_channel": groupings.get("send_channel"),
                **_statistics(resource_object(result.get("statistics")), None),
            }


def account_days(
    client: RESTClient, start: datetime, end: datetime
) -> tuple[date, date]:
    """The account's calendar days that ``[start, end)`` touches, both
    included, in the time zone ``/accounts`` names."""
    zone = "UTC"
    for document in documents(client, "accounts", {"fields[account]": "timezone"}):
        for item in records(document):
            found = resource_object(resource_object(item).get("attributes"))
            zone = str(found.get("timezone") or zone)
    return local_days(start, end, zone)


# Klaviyo refuses a daily series whose timeframe is longer.
SERIES_DAYS = 60
FLOW_GROUPS = (
    "flow_id",
    "flow_message_id",
    "send_channel",
    "flow_name",
    "flow_message_name",
)


def flow_daily(
    client: RESTClient, metric: str, days: tuple[date, date]
) -> Iterator[dict[str, object]]:
    """The flow series report by day, ``days`` both included, as rows of
    ``FLOW_DAILY``: one request, and its pages, per ``SERIES_DAYS`` days."""
    start, last = days
    while start <= last:
        end = min(last, start + timedelta(days=SERIES_DAYS - 1))
        yield from _flow_series(client, metric, (start, end))
        start = end + timedelta(days=1)


def _flow_series(
    client: RESTClient, metric: str, days: tuple[date, date]
) -> Iterator[dict[str, object]]:
    start, end = days
    attributes = {
        "statistics": [name for name, _ in STATISTICS],
        "timeframe": {
            "start": f"{start.isoformat()}T00:00:00",
            "end": f"{end.isoformat()}T23:59:59",
        },
        "interval": "daily",
        "group_by": list(FLOW_GROUPS),
        "conversion_metric_id": metric,
    }
    for page in _report(client, "flow-series-reports", attributes):
        found = page.get("date_times")
        if not isinstance(found, list):
            raise ValueError("The Klaviyo flow series report returned no date_times")
        moments = [str(moment) for moment in cast(list[object], found)]
        for result in _results(page):
            groupings = resource_object(result.get("groupings"))
            values = resource_object(result.get("statistics"))
            for index, moment in enumerate(moments):
                yield {
                    **{name: groupings.get(name) for name in FLOW_GROUPS},
                    "day": date.fromisoformat(moment[:10]),
                    **_statistics(values, index),
                }
