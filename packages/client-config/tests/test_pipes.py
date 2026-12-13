"""``pipes`` in client.yaml lists the client's own pipes that load on their
own (ADR 0050)."""

import pytest

from analytics_client_config import ConfigError, Pipe, Refresh, parse
from tests.test_config import MINIMAL


def test_a_client_lists_no_pipes_by_default() -> None:
    assert parse(MINIMAL).pipes == {}


def test_a_listed_pipe_takes_a_cadence_or_runs_by_hand() -> None:
    config = parse(
        MINIMAL + "pipes:\n  helpdesk:\n    schedule: {refresh: daily}\n  wiki:\n"
    )

    assert config.pipes == {"helpdesk": Pipe(Refresh("daily")), "wiki": Pipe(None)}


@pytest.mark.parametrize(
    ("pipes", "message"),
    [
        ("  42:\n", "pipes keys must be text"),
        ("  Helpdesk:\n", "pipes.Helpdesk must match"),
        ("  klaviyo:\n", "pipes.klaviyo must not reuse the name of a source"),
        ("  shopify:\n", "pipes.shopify must not reuse the name of a source"),
        (
            "  helpdesk:\n    schedule: {refresh: every_5_minutes}\n",
            "pipes.helpdesk.schedule.refresh must be one of hourly, daily, weekly",
        ),
        ("  helpdesk:\n    hosts: [a.example.com]\n", "pipes.helpdesk.hosts is not"),
    ],
)
def test_invalid_pipes_name_the_field(pipes: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + "pipes:\n" + pipes)


def test_a_pipe_may_not_share_a_bigquery_connections_dataset_name() -> None:
    connection = """sources:
  bigquery:
    vendor:
      project: p
      dataset: d
      billing_project: b
      location: US
      history_start: 2024-01-01
      tables: {t: {}}
pipes:
  bigquery_vendor:
"""
    with pytest.raises(ConfigError, match="pipes.bigquery_vendor must not reuse"):
        _ = parse(MINIMAL + connection)


def test_a_pipe_may_share_a_connections_short_name() -> None:
    connection = """sources:
  bigquery:
    vendor:
      project: p
      dataset: d
      billing_project: b
      location: US
      history_start: 2024-01-01
      tables: {t: {}}
pipes:
  vendor:
"""
    config = parse(MINIMAL + connection)
    assert config.enabled("bigquery.vendor")
    assert "vendor" in config.pipes


@pytest.mark.parametrize("name", ["bigquery_vendor", "veracore_oms"])
def test_a_pipe_cannot_use_a_connection_source_prefix_even_when_unlisted(
    name: str,
) -> None:
    """A pipe cannot claim a ``<connection_source>_<name>`` namespace even if
    that connection is currently off, preventing a later collision on enable."""
    with pytest.raises(ConfigError, match="must not reuse the name"):
        _ = parse(MINIMAL + f"pipes:\n  {name}:\n")
