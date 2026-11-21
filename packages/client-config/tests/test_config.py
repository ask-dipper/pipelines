from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from analytics_client_config import (
    BigQueryConnection,
    BigQueryTable,
    ConfigError,
    Ga4,
    GoogleSheets,
    LoopReturns,
    Refresh,
    Schedule,
    Scheduled,
    SheetTab,
    ShopifyCustomers,
    ShopifyOrders,
    SlackAlerts,
    load,
    parse,
)
from analytics_client_config.__main__ import main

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
    schedule:
      start: 2024-01-01T00:00:00Z
      refresh: every_5_minutes
    refresh_workers: 2
    lookback: compare
    history_start: 2023-03-15T00:00:00Z
  shopify_customers:
    schedule: {start: "2024-01-01T00:00:00+00:00", refresh: every_15_minutes}
    collect_tax_id: true
    approved_metafields:
      - {namespace: custom, key: birthday}
  shopify_products:
    schedule: {start: "2024-01-01T00:00:00+00:00", refresh: daily}
  shopify_inventory:
    schedule: {start: "2024-01-01T00:00:00+00:00", refresh: hourly}
  shopify_discounts:
    schedule: {start: "2024-01-01T00:00:00+00:00", refresh: daily}
  loop_returns:
    shop_id: gid://shopify/Shop/123
    history_start: 2024-06-01T00:00:00Z
  tiktok_ads:
    schedule: {start: "2024-01-01T00:00:00Z", refresh: daily}
  google_ads:
    schedule: {start: "2024-01-01T00:00:00Z", refresh: daily}
  bigquery:
    goodday:
      project: vendor-project
      dataset: exports
      billing_project: billing-project
      location: US
      schedule: {start: "2024-01-01T00:00:00Z", refresh: weekly}
      tables:
        inventory_by_item: {mode: snapshot}
        orders:
          mode: change_timestamp
          primary_key: [order_id]
          cursor: updated_at
        customers: {mode: scd2}
  ga4:
    history_start: 2024-02-01
    schedule: {refresh: daily}
  impact_radius:
  google_sheets:
    schedule: {refresh: every_15_minutes}
    sheets:
      - table: products
        spreadsheet_id: fixture-spreadsheet
        sheet_id: 7
        columns: {"SKU ": sku, Category: category}
        text_columns: [sku]
  klaviyo:
    schedule: {start: "2024-01-01T00:00:00+00:00", refresh: daily}
  meta_ads:
    schedule: {start: "2024-01-01T00:00:00Z", refresh: weekly}
  roster:
    schedule: {refresh: daily}
"""

START = datetime(2024, 1, 1, tzinfo=UTC)
CONNECTION = """sources:
  bigquery:
    vendor:
      project: p
      dataset: d
      billing_project: b
      location: US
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
        "ga4",
        "google_ads",
        "google_sheets",
        "impact_radius",
        "klaviyo",
        "loop_returns",
        "meta_ads",
        "roster",
        "shopify_customers",
        "shopify_discounts",
        "shopify_inventory",
        "shopify_orders",
        "shopify_products",
        "tiktok_ads",
    )
    assert config.enabled("bigquery.goodday")
    assert config.sources.google_sheets == GoogleSheets(
        (
            SheetTab(
                "products",
                "fixture-spreadsheet",
                7,
                (("SKU ", "sku"), ("Category", "category")),
                frozenset({"sku"}),
            ),
        ),
        Refresh("every_15_minutes"),
    )
    assert config.sources.bigquery == {
        "goodday": BigQueryConnection(
            project="vendor-project",
            dataset="exports",
            billing_project="billing-project",
            location="US",
            schedule=Schedule(START, "weekly"),
            tables={
                "inventory_by_item": BigQueryTable("snapshot"),
                "orders": BigQueryTable(
                    "change_timestamp", ("order_id",), "updated_at"
                ),
                "customers": BigQueryTable("scd2"),
            },
        )
    }
    assert config.sources.shopify_orders == ShopifyOrders(
        Schedule(START, "every_5_minutes"),
        refresh_workers=2,
        history_start=datetime(2023, 3, 15, tzinfo=UTC),
        lookback="compare",
    )
    assert config.sources.shopify_customers == ShopifyCustomers(
        Schedule(START, "every_15_minutes"),
        collect_tax_id=True,
        approved_metafields=frozenset({("custom", "birthday")}),
    )
    assert config.sources.shopify_products == Scheduled(Schedule(START, "daily"))
    assert config.sources.shopify_inventory == Scheduled(Schedule(START, "hourly"))
    assert config.sources.shopify_discounts == Scheduled(Schedule(START, "daily"))
    assert config.sources.klaviyo == Scheduled(Schedule(START, "daily"))
    assert config.sources.loop_returns == LoopReturns(
        "gid://shopify/Shop/123", datetime(2024, 6, 1, tzinfo=UTC), 0
    )
    assert config.sources.tiktok_ads == Scheduled(Schedule(START, "daily"))
    assert config.sources.google_ads == Scheduled(Schedule(START, "daily"))
    assert config.sources.meta_ads == Scheduled(Schedule(START, "weekly"))
    assert config.sources.ga4 == Ga4(date(2024, 2, 1), Refresh("daily"))
    assert config.alerts.slack == SlackAlerts("https://dagster.example.com")


@pytest.mark.parametrize("value", ["2024-03-10", "'20240310'", "'2024-W10-7'"])
def test_ga4_keeps_iso_date_forms_alongside_shopify_reports(value: str) -> None:
    config = parse(
        MINIMAL + "sources:\n"
        f"  ga4: {{history_start: {value}}}\n"
        "  shopify_sessions: {history_start: 2024-03-10}\n"
    )
    assert config.sources.ga4 == Ga4(date(2024, 3, 10), None)
    assert config.sources.shopify_sessions is not None
    assert config.sources.shopify_sessions.history_start == date(2024, 3, 10)


def test_source_without_schedule_registers_none() -> None:
    config = parse(MINIMAL + "sources:\n  shopify_orders: {}\n")
    assert config.sources.shopify_orders == ShopifyOrders(None, 4, None, "reread")
    config = parse(MINIMAL + "sources:\n  tiktok_ads:\n  meta_ads:\n")
    assert config.sources.tiktok_ads == Scheduled(None)
    assert config.sources.meta_ads == Scheduled(None)
    config = parse(MINIMAL + "sources:\n  google_ads:\n")
    assert config.sources.google_ads == Scheduled(None)
    config = parse(MINIMAL + "sources:\n  ga4: {history_start: 2024-01-01}\n")
    assert config.sources.ga4 == Ga4(date(2024, 1, 1), None)
    sheets = (
        "    sheets: [{table: t, spreadsheet_id: s, sheet_id: 0, columns: {A: a}}]\n"
    )
    config = parse(MINIMAL + "sources:\n  google_sheets:\n" + sheets)
    assert config.sources.google_sheets == GoogleSheets(
        (SheetTab("t", "s", 0, (("A", "a"),)),), None
    )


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
            "sources:\n  shopify_orders: {workers: 2}\n",
            r"sources\.shopify_orders\.workers is not a setting",
        ),
        (
            "sources:\n  shopify_orders:\n    schedule: {start: 2024-01-01}\n",
            r"sources\.shopify_orders\.schedule\.start must be an instant",
        ),
        (
            (
                "sources:\n  shopify_orders:\n"
                "    schedule: {start: '2024-01-01T00:00:00'}\n"
            ),
            r"start must be an instant with a UTC offset",
        ),
        (
            (
                "sources:\n  shopify_orders:\n"
                "    schedule: {start: 2024-01-01T00:00:00Z}\n"
            ),
            (
                r"sources\.shopify_orders\.schedule\.refresh must be one of "
                r"every_5_minutes, every_15_minutes, hourly, daily, weekly"
            ),
        ),
        (
            (
                "sources:\n  shopify_orders:\n"
                "    schedule: {start: 2024-01-01T00:00:00Z, refresh: '*/5 * * * *'}\n"
            ),
            r"schedule\.refresh must be one of every_5_minutes",
        ),
        (
            (
                "sources:\n  shopify_products:\n"
                "    schedule: {start: 2024-01-01T00:00:00Z, "
                "refresh: every_15_minutes}\n"
            ),
            (
                r"sources\.shopify_products\.schedule\.refresh must be one of "
                r"hourly, daily, weekly"
            ),
        ),
        (
            (
                "sources:\n  klaviyo:\n"
                "    schedule: {start: 2024-01-01T00:00:00Z, refresh: hourly}\n"
            ),
            r"sources\.klaviyo\.schedule\.refresh must be one of daily, weekly",
        ),
        (
            "sources:\n  impact_radius: {schedule: {refresh: daily}}\n",
            r"sources\.impact_radius\.schedule is not a setting",
        ),
        (
            "sources:\n  shopify_orders: {history_start: 2023-03-15}\n",
            r"sources\.shopify_orders\.history_start must be an instant",
        ),
        (
            "sources:\n  shopify_orders: {refresh_workers: 0}\n",
            r"refresh_workers must be a whole number of at least 1",
        ),
        (
            "sources:\n  shopify_orders: {lookback: listed}\n",
            r"shopify_orders\.lookback must be one of reread, compare",
        ),
        (
            "sources:\n  loop_returns: {shop_id: '123'}\n",
            r"sources\.loop_returns\.shop_id must match",
        ),
        (
            "sources:\n  loop_returns: {shop_id: 'gid://shopify/Shop/1'}\n",
            r"history_start must be an instant",
        ),
        (
            (
                "sources:\n  shopify_customers:\n"
                "    approved_metafields: [{namespace: custom, key: '*'}]\n"
            ),
            r"approved_metafields\[0\] must name one exact metafield",
        ),
        ("sources:\n  goodday: {}\n", r"sources\.goodday is not a setting"),
        (
            "sources:\n  bigquery:\n    shopify_orders: {}\n",
            r"bigquery\.shopify_orders must not reuse a source name",
        ),
        (
            "sources:\n  bigquery:\n    Vendor: {}\n",
            r"bigquery\.Vendor must match",
        ),
        (
            CONNECTION,
            r"bigquery\.vendor\.tables must be a nonempty mapping",
        ),
        (
            CONNECTION + "      tables: {t: {mode: append}}\n",
            r"tables\.t\.mode must be one of snapshot, scd2, change_timestamp",
        ),
        (
            CONNECTION + "      tables: {t: {mode: change_timestamp}}\n",
            r"tables\.t\.primary_key must be a nonempty list",
        ),
        (
            CONNECTION
            + "      tables: {t: {mode: change_timestamp, primary_key: [id]}}\n",
            r"tables\.t\.cursor must be nonempty text",
        ),
        (
            CONNECTION + "      tables: {t: {mode: snapshot, cursor: at}}\n",
            r"tables\.t\.cursor is not a setting",
        ),
        (
            CONNECTION + "      tables: {t: {mode: scd2, primary_key: [id]}}\n",
            r"tables\.t\.primary_key is not a setting",
        ),
        (
            CONNECTION
            + "      tables: {t: {mode: snapshot}, t_captures: {mode: scd2}}\n",
            r"tables\.t_captures conflicts with the capture table of t",
        ),
        (
            CONNECTION + "      tables: {T: {mode: snapshot}}\n",
            r"tables\.T must match",
        ),
        (
            CONNECTION.replace("project: p", "project: 'bad`p'")
            + "      tables: {t: {mode: scd2}}\n",
            r"bigquery\.vendor\.project must match",
        ),
        ("sources:\n  ga4: {}\n", r"sources\.ga4\.history_start must be a date"),
        (
            "sources:\n  ga4: {history_start: 2024-01-01T00:00:00Z}\n",
            r"sources\.ga4\.history_start must be a date",
        ),
        ("sources:\n  ga4: {history_start: '2024-13-01'}\n", r"must be a date"),
        (
            (
                "sources:\n  ga4:\n    history_start: 2024-01-01\n"
                "    schedule: {start: '2024-01-01T00:00:00Z'}\n"
            ),
            r"sources\.ga4\.schedule\.start is not a setting",
        ),
        (
            (
                "sources:\n  ga4:\n    history_start: 2024-01-01\n"
                "    schedule: {refresh: hourly}\n"
            ),
            r"sources\.ga4\.schedule\.refresh must be one of daily, weekly",
        ),
        (
            "sources:\n  meta_ads: {history_start: 2024-01-01}\n",
            r"meta_ads\.history_start is not a setting",
        ),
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


def test_sheet_tabs_load_into_different_tables() -> None:
    tab = "{table: t, spreadsheet_id: s, sheet_id: 0, columns: {A: a}}"
    body = f"sources:\n  google_sheets:\n    sheets: [{tab}, {tab}]\n"
    with pytest.raises(ConfigError, match="different table for each tab"):
        _ = parse(MINIMAL + body)
