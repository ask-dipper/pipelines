"""client.yaml's settings for the platform around the sources: where failed
runs alert, and when the client's dbt project builds."""

import re
from dataclasses import dataclass

from analytics_client_config.reader import Reader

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


def alerts(reader: Reader) -> Alerts:
    reader.only("slack")
    if not reader.has("slack"):
        return Alerts(None)
    slack = reader.child("slack")
    slack.only("dagster_url")
    return Alerts(SlackAlerts(slack.optional_text("dagster_url", _URL)))


def dbt(reader: Reader) -> Dbt:
    reader.only("build_after_loads")
    return Dbt(reader.boolean("build_after_loads", default=False))
