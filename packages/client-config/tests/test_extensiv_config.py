"""Extensiv's client.yaml block: each named connection's settings."""

import pytest

from analytics_client_config import ConfigError, parse
from tests.test_config import MINIMAL

EXTENSIV = (
    "sources:\n  extensiv:\n    east:\n"
    "      customer_id: '12'\n      facility_id: '3'\n"
    "      time_zone: America/New_York\n      history_start: 2025-01-01\n"
)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        (
            "customer_id: '12'",
            "customer_id: abc",
            r"extensiv\.east\.customer_id must match",
        ),
        (
            "facility_id: '3'",
            "facility_id: '0'",
            r"extensiv\.east\.facility_id must match",
        ),
        (
            "time_zone: America/New_York",
            "time_zone: Mars/Olympus",
            r"extensiv\.east\.time_zone must be an IANA time zone",
        ),
    ],
)
def test_extensiv_settings_name_the_bad_field(old: str, new: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + EXTENSIV.replace(old, new), "client.yaml")


def test_extensiv_set_directly_says_to_name_the_account() -> None:
    flat = "sources:\n  extensiv: {customer_id: '12', history_start: 2025-01-01}\n"

    with pytest.raises(
        ConfigError, match="list each connection under a connection name"
    ):
        _ = parse(MINIMAL + flat, "client.yaml")
