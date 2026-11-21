import pytest

from analytics_client_config import ConfigError, Dbt, parse
from tests.test_config import MINIMAL


def test_builds_wait_for_a_person_by_default() -> None:
    assert parse(MINIMAL).dbt == Dbt(build_after_loads=False)


def test_build_after_loads_turns_on_automatic_builds() -> None:
    config = parse(MINIMAL + "dbt:\n  build_after_loads: true\n")

    assert config.dbt == Dbt(build_after_loads=True)


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ("dbt: {build_after_loads: sometimes}\n", r"build_after_loads must be true"),
        ("dbt: {schedule: daily}\n", r"dbt\.schedule is not a setting"),
        ("dbt: nightly\n", r"dbt must be a mapping"),
    ],
)
def test_invalid_dbt_settings_name_the_field(extra: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + extra, "client.yaml")
