import pytest

from analytics_client_config import ConfigError, DuckLakeSettings, parse
from tests.test_config import MINIMAL

SNOWFLAKE = MINIMAL.replace("warehouse: ducklake", "warehouse: snowflake")


def test_a_ducklake_keeps_a_week_of_time_travel_by_default() -> None:
    assert parse(MINIMAL).ducklake == DuckLakeSettings(time_travel_days=7)


def test_a_client_names_how_many_days_of_time_travel_its_lake_keeps() -> None:
    config = parse(MINIMAL + "ducklake:\n  time_travel_days: 30\n")

    assert config.ducklake == DuckLakeSettings(time_travel_days=30)


def test_a_snowflake_client_has_no_lake_settings() -> None:
    assert parse(SNOWFLAKE).ducklake is None


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (
            MINIMAL + "ducklake: {time_travel_days: 0}\n",
            r"ducklake\.time_travel_days must be a whole number of at least 1",
        ),
        (
            MINIMAL + "ducklake: {time_travel_days: '7'}\n",
            r"ducklake\.time_travel_days must be a whole number",
        ),
        (
            MINIMAL + "ducklake: {keep: 7}\n",
            r"ducklake\.keep is not a setting",
        ),
        (
            SNOWFLAKE + "ducklake: {time_travel_days: 7}\n",
            r"ducklake is a setting of warehouse: ducklake only",
        ),
    ],
)
def test_invalid_lake_settings_name_the_field(text: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(text, "client.yaml")
