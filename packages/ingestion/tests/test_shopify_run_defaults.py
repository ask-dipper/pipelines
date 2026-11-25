"""A Shopify load started with no settings refreshes its source; a given
window is reread as given."""

from datetime import UTC, datetime, timedelta

import pytest
from analytics_client_config import parse

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.defs import shopify_orders
from analytics_ingestion.shopify.dagster import ShopifyLoadConfig

SEED = datetime(2026, 10, 14, 15, tzinfo=UTC)
WINDOW = {"start": "2026-10-01T00:00:00+00:00", "end": "2026-10-01T01:00:00+00:00"}
SPECS = {
    "shopify_orders": shopify_orders.SPEC,
}
# The kind each source uses to reread a given window.
WINDOW_KINDS = {
    "shopify_orders": "lookback",
}


def client(source: str, scheduled: bool = True) -> ClientConfig:
    schedule = f"{{schedule: {{start: '{SEED.isoformat()}', refresh: daily}}}}"
    return parse(
        "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
        f"warehouse: ducklake\nsources:\n  {source}: {schedule if scheduled else ''}\n"
    )


def recent(instant: datetime) -> bool:
    return timedelta(0) <= datetime.now(UTC) - instant < timedelta(minutes=1)


@pytest.mark.parametrize("source", list(SPECS))
def test_no_settings_refresh_from_the_schedule_start_until_now(source: str) -> None:
    run = SPECS[source].parse("run", ShopifyLoadConfig(), client(source))

    assert run.kind == "refresh"
    assert recent(run.end)
    # Used only by the first refresh; later ones resume from the cursor.
    assert run.start == SEED


@pytest.mark.parametrize("source", list(SPECS))
def test_a_first_refresh_with_nowhere_to_start_is_refused(source: str) -> None:
    """Reading all history by default could take hours, so nothing guesses."""
    with pytest.raises(ValueError, match=r"schedule\.start"):
        _ = SPECS[source].parse("run", ShopifyLoadConfig(), client(source, False))


@pytest.mark.parametrize("source", list(SPECS))
def test_a_given_window_is_reread_as_given(source: str) -> None:
    run = SPECS[source].parse(
        "run",
        ShopifyLoadConfig(start=WINDOW["start"], end=WINDOW["end"]),
        client(source),
    )

    assert run.kind == WINDOW_KINDS[source]
    assert run.end == datetime(2026, 10, 1, 1, tzinfo=UTC)
    assert run.start == datetime(2026, 10, 1, tzinfo=UTC)


def test_a_window_kind_without_a_start_is_refused() -> None:
    config = ShopifyLoadConfig(kind="lookback")

    with pytest.raises(ValueError, match="start"):
        _ = SPECS["shopify_orders"].parse("run", config, client("shopify_orders"))
