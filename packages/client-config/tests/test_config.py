from datetime import date, time
from pathlib import Path

import pytest

from analytics_client_config import (
    ConfigError,
    Refresh,
    Refreshed,
    SlackAlerts,
    Windowed,
    load,
    parse,
)
from analytics_client_config.__main__ import main
from analytics_client_config.sources import (
    extensiv,
    ga4,
    google_ads,
    google_search_console,
    google_sheets,
    impact_radius,
    klaviyo,
    loop_returns,
    meta_ads,
    okendo,
    shopify,
    tiktok_ads,
    veracore,
)

MINIMAL = """
version: 1
client: sample-brand
reporting_time_zone: America/New_York
warehouse: ducklake
"""

FULL = """
version: 1
client: sample-brand
reporting_time_zone: America/New_York
warehouse: snowflake
alerts:
  slack:
    dagster_url: https://dagster.example.com
sources:
  shopify_orders:
    history_start: 2023-03-15
    schedule: {refresh: every_5_minutes}
  shopify_customers:
    history_start: 2024-02-01
    schedule: {refresh: daily}
    collect_tax_id: true
    approved_metafields:
      - {namespace: custom, key: birthday}
  shopify_products:
    schedule: {refresh: daily}
  shopify_inventory:
    schedule: {refresh: hourly}
  shopify_discounts:
    history_start: 2024-02-01
    schedule: {refresh: daily}
  loop_returns:
    shop_id: gid://shopify/Shop/123
    history_start: 2024-06-01
    schedule: {refresh: hourly}
  tiktok_ads:
    history_start: 2024-03-01
    schedule: {refresh: daily}
  google_ads:
    history_start: 2024-03-01
    schedule: {refresh: daily}
  bigquery:
    goodday:
      project: vendor-project
      dataset: exports
      billing_project: billing-project
      location: US
      history_start: 2024-01-01
      schedule: {refresh: weekly}
      tables:
        inventory_by_item: {keep_history: true}
        orders: {window_column: updated_at, primary_key: [order_id]}
  snowflake:
    heap:
      database: HEAP_SHARE
      schema: main
      warehouse: LOADING
      history_start: 2024-01-01
      schedule: {refresh: daily}
      tables:
        users:
        all_events: {window_column: time, primary_key: [event_id]}
  ga4: {history_start: 2024-02-01, schedule: {refresh: daily}}
  google_search_console: {history_start: 2025-08-01, schedule: {refresh: daily}}
  impact_radius: {history_start: 2025-03-01, schedule: {refresh: hourly}}
  google_sheets:
    catalog:
      schedule: {refresh: every_15_minutes}
      tables:
        products: {spreadsheet_id: fixture-spreadsheet, tab_id: 1789}
  klaviyo: {history_start: 2024-06-01, schedule: {refresh: daily}}
  meta_ads_objects: {history_start: 2024-03-01, schedule: {refresh: daily}}
  meta_ads_insights: {history_start: 2024-03-01, schedule: {refresh: weekly}}
  meta_ads_breakdowns: {history_start: 2024-03-01, schedule: {refresh: daily}}
  meta_ads_hourly: {history_start: 2024-03-01, schedule: {refresh: daily}}
  roster: {history_start: 2024-06-01, schedule: {refresh: daily}}
  fairing: {history_start: 2024-06-01, schedule: {refresh: daily}}
  okendo: {schedule: {refresh: daily}}
  veracore:
    east: {history_start: 2025-01-01, schedule: {refresh: daily}}
  extensiv:
    east:
      customer_id: "12"
      facility_id: "3"
      time_zone: America/Chicago
      history_start: 2025-01-01
      schedule: {refresh: daily}
  gorgias: {history_start: 2024-06-01, schedule: {refresh: daily}}
  postscript: {history_start: 2024-06-01, schedule: {refresh: daily}}
  rivo: {history_start: 2024-06-01, schedule: {refresh: daily}}
  northbeam: {history_start: 2024-06-01, schedule: {refresh: daily}}
"""


def test_minimal_file_enables_nothing() -> None:
    config = parse(MINIMAL)
    assert config.client == "sample-brand"
    assert config.warehouse == "ducklake"
    assert config.sources.enabled == ()
    assert config.alerts.slack is None


def test_full_file_parses_every_setting() -> None:
    config = parse(FULL)
    assert config.sources.enabled == (
        "bigquery.goodday",
        "extensiv.east",
        "fairing",
        "ga4",
        "google_ads",
        "google_search_console",
        "google_sheets.catalog",
        "gorgias",
        "impact_radius",
        "klaviyo",
        "loop_returns",
        "meta_ads_breakdowns",
        "meta_ads_hourly",
        "meta_ads_insights",
        "meta_ads_objects",
        "northbeam",
        "okendo",
        "postscript",
        "rivo",
        "roster",
        "shopify_customers",
        "shopify_discounts",
        "shopify_inventory",
        "shopify_orders",
        "shopify_products",
        "snowflake.heap",
        "tiktok_ads",
        "veracore.east",
    )
    sheets = config.sources.connections_of(google_sheets.SOURCE)["catalog"]
    assert sheets.schedule == Refresh("every_15_minutes")
    assert config.sources.get(shopify.ORDERS) == Windowed(
        date(2023, 3, 15), Refresh("every_5_minutes")
    )
    assert config.sources.get(shopify.CUSTOMERS) == shopify.ShopifyCustomers(
        date(2024, 2, 1),
        Refresh("daily"),
        collect_tax_id=True,
        approved_metafields=frozenset({("custom", "birthday")}),
    )
    assert config.sources.get(shopify.PRODUCTS) == Refreshed(Refresh("daily"))
    assert config.sources.get(shopify.INVENTORY) == Refreshed(Refresh("hourly"))
    assert config.sources.get(shopify.DISCOUNTS) == config.sources.get(ga4.SOURCE)
    assert config.sources.get(klaviyo.SOURCE) == Windowed(
        date(2024, 6, 1), Refresh("daily")
    )
    assert config.sources.get(loop_returns.SOURCE) == loop_returns.LoopReturns(
        "gid://shopify/Shop/123", date(2024, 6, 1), Refresh("hourly")
    )
    assert config.sources.get(tiktok_ads.SOURCE) == Windowed(
        date(2024, 3, 1), Refresh("daily")
    )
    assert config.sources.get(google_ads.SOURCE) == Windowed(
        date(2024, 3, 1), Refresh("daily")
    )
    for source, refresh in (
        (meta_ads.OBJECTS, Refresh("daily")),
        (meta_ads.INSIGHTS, Refresh("weekly")),
        (meta_ads.BREAKDOWNS, Refresh("daily")),
        (meta_ads.HOURLY, Refresh("daily")),
    ):
        assert config.sources.get(source) == Windowed(date(2024, 3, 1), refresh)
    assert config.sources.get(ga4.SOURCE) == Windowed(
        date(2024, 2, 1), Refresh("daily")
    )
    assert config.sources.get(google_search_console.SOURCE) == Windowed(
        date(2025, 8, 1), Refresh("daily")
    )
    assert config.sources.get(impact_radius.SOURCE) == Windowed(
        date(2025, 3, 1), Refresh("hourly")
    )
    assert config.sources.get(okendo.SOURCE) == Refreshed(Refresh("daily"))
    assert config.sources.connections_of(veracore.SOURCE) == {
        "east": Windowed(date(2025, 1, 1), Refresh("daily"))
    }
    assert config.sources.connections_of(extensiv.SOURCE) == {
        "east": extensiv.ExtensivConnection(
            "12", "3", "America/Chicago", date(2025, 1, 1), Refresh("daily")
        )
    }
    assert config.alerts.slack == SlackAlerts("https://dagster.example.com")


@pytest.mark.parametrize("value", ["2024-03-10", "'20240310'", "'2024-W10-7'"])
def test_ga4_keeps_iso_date_forms_alongside_shopify_reports(value: str) -> None:
    config = parse(
        MINIMAL + "sources:\n"
        f"  ga4: {{history_start: {value}}}\n"
        "  shopify_sessions: {history_start: 2024-03-10}\n"
    )
    assert config.sources.get(ga4.SOURCE) == Windowed(date(2024, 3, 10), None)
    sessions = config.sources.get(shopify.SESSIONS)
    assert sessions is not None
    assert sessions.history_start == date(2024, 3, 10)


def test_a_daily_or_weekly_schedule_may_name_its_time_of_day() -> None:
    config = parse(
        MINIMAL + "sources:\n"
        "  shopify_products:\n    schedule: {refresh: daily, at: '00:00'}\n"
        "  ga4:\n    history_start: 2024-01-01\n"
        '    schedule: {refresh: weekly, at: "18:30"}\n'
    )

    assert config.sources.get(shopify.PRODUCTS) == Refreshed(
        Refresh("daily", time(0, 0))
    )
    assert config.sources.get(ga4.SOURCE) == Windowed(
        date(2024, 1, 1), Refresh("weekly", time(18, 30))
    )


@pytest.mark.parametrize(
    ("schedule", "message"),
    [
        (
            "{refresh: hourly, at: '00:00'}",
            r"schedule\.at needs a refresh of daily or weekly; hourly has no time",
        ),
        ("{refresh: daily, at: 6:30}", r"schedule\.at must be a quoted time of day"),
        ("{refresh: daily, at: '6:30'}", r"schedule\.at must match"),
        ("{refresh: daily, at: '24:00'}", r"schedule\.at must match"),
        ("{refresh: daily, at: '12:00:00'}", r"schedule\.at must match"),
    ],
)
def test_a_bad_time_of_day_names_the_setting(schedule: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(
            MINIMAL + f"sources:\n  shopify_products:\n    schedule: {schedule}\n"
        )


def test_source_without_schedule_registers_none() -> None:
    config = parse(MINIMAL + "sources:\n  ga4: {history_start: 2024-01-01}\n")
    assert config.sources.get(ga4.SOURCE) == Windowed(date(2024, 1, 1), None)


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ("colour: blue\n", r"colour is not a setting"),
        ("sources:\n  shopify: {}\n", r"sources\.shopify is not a setting"),
        (
            "sources:\n  tiktok_ads: {advertiser_id: '1'}\n",
            r"sources\.tiktok_ads\.advertiser_id is not a setting",
        ),
        (
            "sources:\n  google_ads: {customer_id: '1'}\n",
            r"sources\.google_ads\.customer_id is not a setting",
        ),
        (
            "sources:\n  shopify_orders: {history_start: 2023-03-15, workers: 2}\n",
            r"sources\.shopify_orders\.workers is not a setting",
        ),
        (
            (
                "sources:\n  shopify_orders:\n"
                "    {history_start: 2023-03-15, schedule: {}}\n"
            ),
            (
                r"sources\.shopify_orders\.schedule\.refresh must be one of "
                r"every_5_minutes, every_15_minutes, every_30_minutes, hourly, daily, "
                r"weekly"
            ),
        ),
        (
            (
                "sources:\n  shopify_orders:\n"
                "    {history_start: 2023-03-15, schedule: {refresh: '*/5 * * * *'}}\n"
            ),
            r"schedule\.refresh must be one of every_5_minutes",
        ),
        (
            (
                "sources:\n  shopify_products:\n"
                "    schedule: {refresh: every_15_minutes}\n"
            ),
            (
                r"sources\.shopify_products\.schedule\.refresh must be one of "
                r"hourly, daily, weekly"
            ),
        ),
        (
            "sources:\n  loop_returns: {shop_id: '123'}\n",
            r"sources\.loop_returns\.shop_id must match",
        ),
        (
            "sources:\n  loop_returns: {shop_id: 'gid://shopify/Shop/1'}\n",
            r"history_start must be a date",
        ),
        (
            (
                "sources:\n  shopify_customers:\n    history_start: 2024-01-01\n"
                "    approved_metafields: [{namespace: custom, key: '*'}]\n"
            ),
            r"approved_metafields\[0\] must name one exact metafield",
        ),
        ("sources:\n  goodday: {}\n", r"sources\.goodday is not a setting"),
        (
            "sources:\n  ga4: {history_start: 2024-01-01T00:00:00Z}\n",
            r"sources\.ga4\.history_start must be a date",
        ),
        ("sources:\n  ga4: {history_start: '2024-13-01'}\n", r"must be a date"),
        ("alerts:\n  slack: {dagster_url: dagster}\n", r"dagster_url must match"),
        ("alerts:\n  email: {}\n", r"alerts\.email is not a setting"),
    ],
)
def test_invalid_settings_name_the_field(extra: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + extra, "client.yaml")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (MINIMAL.replace("version: 1", "version: 2"), r"version must be 1"),
        (MINIMAL.replace("America/New_York", "Mars/Base"), r"IANA time zone"),
        (MINIMAL.replace("ducklake", "motherduck"), r"warehouse must be one of"),
        (MINIMAL.replace("sample-brand", "Sample Brand"), r"client must match"),
        ("- a\n- list\n", r"client\.yaml: file must be a mapping"),
        ("key: [unclosed\n", r"not valid YAML"),
    ],
)
def test_invalid_top_level_settings(text: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(text, "client.yaml")


def test_load_reads_the_named_file(tmp_path: Path) -> None:
    path = tmp_path / "client.yaml"
    _ = path.write_text(MINIMAL)
    assert load({"ANALYTICS_CLIENT_CONFIG": str(path)}).client == "sample-brand"


def test_load_names_a_missing_file(tmp_path: Path) -> None:
    missing = tmp_path / "absent.yaml"
    with pytest.raises(ConfigError, match=r"absent\.yaml: client configuration"):
        _ = load({"ANALYTICS_CLIENT_CONFIG": str(missing)})


def test_load_rejects_a_relative_path() -> None:
    with pytest.raises(ConfigError, match="must be an absolute path"):
        _ = load({"ANALYTICS_CLIENT_CONFIG": "client.yaml"})


def test_cli_reports_success_and_errors(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    good = tmp_path / "good.yaml"
    _ = good.write_text(FULL)
    bad = tmp_path / "bad.yaml"
    _ = bad.write_text(MINIMAL + "colour: blue\n")
    assert main(["check", str(good)]) == 0
    assert "client sample-brand is valid" in capsys.readouterr().out
    assert main(["check", str(bad)]) == 1
    assert "colour is not a setting" in capsys.readouterr().err
    assert main([]) == 2


@pytest.mark.parametrize(
    ("extra", "path"),
    [
        ("client: other", "client"),
        ("sources: {klaviyo: {}, klaviyo: {}}", "sources.klaviyo"),
        (
            "sources: {shopify_customers: {approved_metafields: [{key: a, key: b}]}}",
            "sources.shopify_customers.approved_metafields[0].key",
        ),
    ],
)
def test_duplicate_keys(extra: str, path: str) -> None:
    with pytest.raises(ConfigError) as error:
        _ = parse(MINIMAL + extra, "sample.yaml")
    assert str(error.value) == f"sample.yaml: {path} is set twice"


@pytest.mark.parametrize("zone", ["localtime", "Factory", "posixrules", "posix/UTC"])
def test_system_time_zones(zone: str) -> None:
    with pytest.raises(ConfigError, match="reporting_time_zone must be an IANA"):
        _ = parse(MINIMAL.replace("America/New_York", zone))


@pytest.mark.parametrize("version", ["true", "1.0"])
def test_version_is_an_integer(version: str) -> None:
    with pytest.raises(ConfigError, match="version must be 1"):
        _ = parse(MINIMAL.replace("version: 1", f"version: {version}"))


@pytest.mark.parametrize("value", ["false", "0", "''", "{}"])
def test_metafields_require_a_list(value: str) -> None:
    with pytest.raises(ConfigError, match="approved_metafields must be a list"):
        _ = parse(
            MINIMAL
            + "sources:\n  shopify_customers:\n    history_start: 2024-01-01\n"
            + f"    approved_metafields: {value}"
        )


def test_yaml_syntax_location() -> None:
    with pytest.raises(ConfigError, match="sample.yaml: .*line 2, column 1"):
        _ = parse("client: [\n}", "sample.yaml")
