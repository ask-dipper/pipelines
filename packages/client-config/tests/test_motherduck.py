"""``warehouse: motherduck`` in client.yaml (ADR 0096)."""

import pytest

from analytics_client_config import ConfigError, parse
from tests.test_config import MINIMAL

MOTHERDUCK = MINIMAL.replace("warehouse: ducklake", "warehouse: motherduck")


def test_motherduck_is_a_warehouse() -> None:
    config = parse(MOTHERDUCK)
    assert config.warehouse == "motherduck"
    assert config.ducklake is None


def test_a_motherduck_client_may_not_set_lake_settings() -> None:
    with pytest.raises(ConfigError, match="warehouse: ducklake only"):
        _ = parse(MOTHERDUCK + "ducklake: {time_travel_days: 7}\n", "client.yaml")
