from datetime import date

import pytest

from analytics_client_config import ConfigError, GoogleSearchConsole, Refresh, parse

HEAD = """
version: 1
client: sample-brand
reporting_time_zone: America/New_York
warehouse: ducklake
sources:
  google_search_console:
"""


@pytest.mark.parametrize("site", ["sc-domain:example.com", "https://www.example.com/"])
def test_a_property_is_a_domain_or_a_url_prefix(site: str) -> None:
    config = parse(
        HEAD + f"    site_url: '{site}'\n    history_start: 2025-08-01\n"
        "    schedule: {refresh: daily}\n"
    )

    assert config.sources.google_search_console == GoogleSearchConsole(
        site, date(2025, 8, 1), Refresh("daily")
    )
    assert config.enabled("google_search_console")


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (
            "    site_url: example.com\n    history_start: 2025-08-01\n",
            r"sources\.google_search_console\.site_url must match",
        ),
        (
            "    site_url: https://www.example.com\n    history_start: 2025-08-01\n",
            r"sources\.google_search_console\.site_url must match",
        ),
        ("    site_url: sc-domain:example.com\n", r"history_start must be a date"),
        (
            (
                "    site_url: sc-domain:example.com\n    history_start: 2025-08-01\n"
                "    schedule: {refresh: hourly}\n"
            ),
            r"sources\.google_search_console\.schedule\.refresh",
        ),
    ],
)
def test_a_bad_block_names_its_setting(body: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(HEAD + body)
