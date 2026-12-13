"""client.yaml's settings for the platform around the sources: where failed
runs alert, when the client's dbt project builds, and how long a DuckLake
keeps its history."""

import re
from dataclasses import dataclass

from analytics_client_config.reader import Reader

PLATFORM_SETTINGS = {
    "alerts": ("slack",),
    "alerts.slack": ("dagster_url",),
    "dbt": ("build_after_loads",),
    "ducklake": ("time_travel_days",),
}

_URL = re.compile(r"https?://[^\s]+")


@dataclass(frozen=True)
class SlackAlerts:
    """Failed runs post to the Slack webhook whose URL is in the file named by
    ``SLACK_WEBHOOK_PATH``."""

    # Links each message to the run when set.
    dagster_url: str | None


@dataclass(frozen=True)
class Alerts:
    slack: SlackAlerts | None


@dataclass(frozen=True)
class Dbt:
    """``build_after_loads`` starts a build of the client's dbt project once
    loads have changed raw data; False leaves builds to be started by hand."""

    build_after_loads: bool


@dataclass(frozen=True)
class DuckLakeSettings:
    """``time_travel_days``: how many days of snapshots a DuckLake keeps for
    time travel. Nightly maintenance expires older ones and deletes the files
    only they read (ADR 0078)."""

    time_travel_days: int


# The user's choice: a week of time travel unless client.yaml names another.
DEFAULT_TIME_TRAVEL_DAYS = 7


def alerts(reader: Reader) -> Alerts:
    reader.only(*PLATFORM_SETTINGS["alerts"])
    if not reader.has("slack"):
        return Alerts(None)
    slack = reader.child("slack")
    slack.only(*PLATFORM_SETTINGS["alerts.slack"])
    return Alerts(SlackAlerts(slack.optional_text("dagster_url", _URL)))


def dbt(reader: Reader) -> Dbt:
    reader.only(*PLATFORM_SETTINGS["dbt"])
    return Dbt(reader.boolean("build_after_loads", default=False))


def ducklake(parent: Reader, warehouse: str) -> DuckLakeSettings | None:
    """The ``ducklake`` block of ``parent``: its default on a DuckLake, and
    None on another warehouse, which may not set it."""
    reader = parent.child("ducklake")
    reader.only(*PLATFORM_SETTINGS["ducklake"])
    days = reader.integer("time_travel_days", DEFAULT_TIME_TRAVEL_DAYS, minimum=1)
    if warehouse == "ducklake":
        return DuckLakeSettings(days)
    if parent.has("ducklake"):
        raise parent.error("is a setting of warehouse: ducklake only", "ducklake")
    return None
