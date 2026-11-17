"""Offline report extraction contracts, using the real pinned GraphQL client."""

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from analytics_ingestion.shopify.client import (
    Budget,
    ExecutionLimits,
    HttpResponse,
    ShopifyClient,
)
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object, load_object
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.reports import (
    ReportKind,
    report_rows,
    report_shop,
    shop_currency,
)

DAY = date(2026, 11, 1)
ZONE = ZoneInfo("America/New_York")
SESSION_COUNTS = (
    "sessions",
    "sessions_with_cart_additions",
    "sessions_that_reached_checkout",
    "sessions_that_completed_checkout",
)
LANDING_COUNTS = (
    "sessions",
    "bounces",
    "pageviews",
    "sessions_with_cart_additions",
    "sessions_that_completed_checkout",
)


class Reports:
    def __init__(self, answers: list[JsonObject]) -> None:
        self.answers = answers
        self.calls: list[JsonObject] = []
        self.client = ShopifyClient(
            "fixture.myshopify.com", "offline", Budget(ExecutionLimits()), self
        )

    def post(
        self,
        url: str,
        body: bytes,
        headers: Mapping[str, str],  # noqa: ARG002  # implements the Transport protocol
        timeout: float,  # noqa: ARG002  # implements the Transport protocol
    ) -> HttpResponse:
        assert f"/admin/api/{API_VERSION}/" in url
        self.calls.append(load_object(body, "request"))
        return HttpResponse(
            200, API_VERSION, None, json.dumps(self.answers.pop(0)).encode()
        )


def page(items: list[JsonObject]) -> JsonObject:
    return {
        "data": {"shopifyqlQuery": {"parseErrors": [], "tableData": {"rows": items}}}
    }


def session(**changes: object) -> JsonObject:
    return {
        "hour": "2026-11-01T05:00:00Z",
        "session_device_type": "mobile",
        "session_country_code": "US",
        "traffic_type": "direct",
        "marketing_channel": None,
        "human_or_bot_session": "human",
        **dict.fromkeys(SESSION_COUNTS, "1"),
        **changes,
    }


def landing(**changes: object) -> JsonObject:
    return {
        "day": "2026-11-01",
        "landing_page_type": "product",
        "landing_page_path": "/products/Case",
        "human_or_bot_session": "human",
        **dict.fromkeys(LANDING_COUNTS, "1"),
        **changes,
    }


def test_sessions_preserve_fallback_hours_and_unknown_bot() -> None:
    fake = Reports(
        [
            page(
                [
                    session(),
                    session(hour="2026-11-01T06:00:00Z", human_or_bot_session=None),
                ]
            )
        ]
    )
    rows = report_rows(fake.client, "sessions", DAY, ZONE)
    assert [row["hour"] for row in rows] == [
        datetime(2026, 11, 1, hour, tzinfo=UTC) for hour in (5, 6)
    ]
    assert [row["is_bot"] for row in rows] == [False, None]
    assert rows[0]["day"] == DAY
    assert rows[0]["sessions"] == 1
    assert rows[0]["country_code"] == "US"
    query = str(as_object(fake.calls[0]["variables"], "variables")["query"])
    assert "LIMIT 5000 OFFSET 0" in query
    for group in (
        "hour",
        "session_device_type",
        "session_country_code",
        "traffic_type",
        "marketing_channel",
        "human_or_bot_session",
    ):
        assert f"{group} ASC" in query


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_pagination_and_zero_duplicate_detection(kind: ReportKind) -> None:
    items = [
        session(session_country_code=str(i), **dict.fromkeys(SESSION_COUNTS, 0))
        if kind == "sessions"
        else landing(
            landing_page_path=f"/products/{i}", **dict.fromkeys(LANDING_COUNTS, 0)
        )
        for i in range(5000)
    ]
    fake = Reports([page(items), page([items[0]])])
    with pytest.raises(ShopifyIngestionError, match="twice|duplicate"):
        report_rows(fake.client, kind, DAY, ZONE)
    assert "OFFSET 5000" in str(
        as_object(fake.calls[1]["variables"], "variables")["query"]
    )


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_complete_second_page_and_empty_day(kind: ReportKind) -> None:
    items = [
        session(session_country_code=str(i))
        if kind == "sessions"
        else landing(landing_page_path=f"/products/{i}")
        for i in range(5000)
    ]
    fake = Reports([page(items), page([])])
    assert len(report_rows(fake.client, kind, DAY, ZONE)) == 5000
    assert len(fake.calls) == 2
    assert report_rows(Reports([page([])]).client, kind, DAY, ZONE) == []


@pytest.mark.parametrize("value", [True, False, -1, "-1", 1.5, "1.0", None, "NaN", "²"])
@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_invalid_counts_fail_even_on_zero_or_redacted_rows(
    value: object, kind: ReportKind
) -> None:
    item = (
        session(sessions=0, sessions_with_cart_additions=value)
        if kind == "sessions"
        else landing(sessions=0, landing_page_path="/account/private", bounces=value)
    )
    with pytest.raises(ShopifyIngestionError):
        report_rows(Reports([page([item])]).client, kind, DAY, ZONE)


@pytest.mark.parametrize(
    "changes",
    [
        {"hour": "2026-11-01T03:00:00Z"},
        {"hour": "2026-11-02T05:00:00Z"},
        {"hour": "2026-11-01T05:00:00"},
        {"human_or_bot_session": "unknown"},
        {"session_device_type": 4},
    ],
)
def test_session_boundaries_fail(changes: JsonObject) -> None:
    with pytest.raises(ShopifyIngestionError):
        report_rows(Reports([page([session(**changes)])]).client, "sessions", DAY, ZONE)


@pytest.mark.parametrize(
    "value", ["2026-10-31", "2026-11-02", "not-a-day", "2026-11-01T00:00:00Z"]
)
def test_landing_day_is_shop_local(value: str) -> None:
    with pytest.raises(ShopifyIngestionError):
        report_rows(
            Reports([page([landing(day=value)])]).client, "landing_pages", DAY, ZONE
        )


@pytest.mark.parametrize(
    "kind,field",
    [
        ("sessions", "human_or_bot_session"),
        ("sessions", "session_device_type"),
        ("sessions", "sessions"),
        ("landing_pages", "day"),
        ("landing_pages", "landing_page_path"),
    ],
)
def test_missing_selected_fields_fail(kind: ReportKind, field: str) -> None:
    item = session() if kind == "sessions" else landing()
    del item[field]
    with pytest.raises(ShopifyIngestionError):
        report_rows(Reports([page([item])]).client, kind, DAY, ZONE)


def test_landing_paths_are_private_case_preserving_and_aggregated() -> None:
    paths = [
        "/products/Case?email=private",
        "/products/Case#private",
        "/products/case",
        "/account/private",
        "/orders/token",
        "/?secret",
        "/collections/Summer",
        "/pages/About",
        "/blogs/News/Post",
    ]
    rows = report_rows(
        Reports([page([landing(landing_page_path=p) for p in paths])]).client,
        "landing_pages",
        DAY,
        ZONE,
    )
    totals = {row["landing_page_path"]: row["sessions"] for row in rows}
    assert totals == {
        "/products/Case": 2,
        "/products/case": 1,
        None: 2,
        "/": 1,
        "/collections/Summer": 1,
        "/pages/About": 1,
        "/blogs/News/Post": 1,
    }
    assert all(row["pageviews"] == row["sessions"] for row in rows)


@pytest.mark.parametrize(
    "path",
    [
        "https://secret.example/products/a",
        "//secret/products/a",
        "/products/../account/token",
        "/products/%2e%2e/account/token",
        "/products/a\\account\\token",
        "/products/a\nprivate",
        "/products/person@example.com",
    ],
)
def test_unsafe_public_looking_paths_are_redacted(path: str) -> None:
    rows = report_rows(
        Reports([page([landing(landing_page_path=path)])]).client,
        "landing_pages",
        DAY,
        ZONE,
    )
    assert rows[0]["landing_page_path"] is None


@pytest.mark.parametrize(
    "result",
    [
        {},
        {"parseErrors": []},
        {"parseErrors": [], "tableData": {}},
        {"parseErrors": [], "tableData": {"rows": None}},
        {"tableData": {"rows": []}},
        {"parseErrors": ["private-vendor-message"], "tableData": {"rows": []}},
    ],
)
def test_partial_results_fail_without_vendor_payloads(result: JsonObject) -> None:
    with pytest.raises(ShopifyIngestionError) as error:
        report_rows(
            Reports([{"data": {"shopifyqlQuery": result}}]).client,
            "sessions",
            DAY,
            ZONE,
        )
    assert "private-vendor-message" not in str(error.value)


def test_graphql_partial_data_is_rejected() -> None:
    answer = page([session()])
    answer["errors"] = [{"message": "private-vendor-message"}]
    with pytest.raises(ShopifyIngestionError) as error:
        report_rows(Reports([answer]).client, "sessions", DAY, ZONE)
    assert "private-vendor-message" not in str(error.value)


def facts() -> JsonObject:
    return {
        "shop": {"id": "gid://shopify/Shop/1", "ianaTimezone": ZONE.key},
        "currentAppInstallation": {"accessScopes": [{"handle": "read_reports"}]},
    }


def test_report_shop_uses_minimal_facts() -> None:
    fake = Reports([{"data": facts()}])
    assert report_shop(fake.client) == ("gid://shopify/Shop/1", ZONE)
    query = str(fake.calls[0]["query"])
    assert "ianaTimezone" in query
    assert "currencyCode" not in query
    assert "myshopifyDomain" not in query


@pytest.mark.parametrize(
    "field,value",
    [
        ("id", "gid://shopify/Order/1"),
        ("id", None),
        ("ianaTimezone", "Invalid/Private"),
        ("ianaTimezone", "/secret"),
        ("ianaTimezone", None),
    ],
)
def test_report_shop_rejects_invalid_facts(field: str, value: object) -> None:
    data = facts()
    shop = as_object(data["shop"], "shop")
    shop[field] = value
    data["shop"] = shop
    with pytest.raises(ShopifyIngestionError):
        report_shop(Reports([{"data": data}]).client)


def test_zero_rows_and_bot_classification_are_preserved() -> None:
    item = session(human_or_bot_session="bot", **dict.fromkeys(SESSION_COUNTS, 0))
    rows = report_rows(Reports([page([item])]).client, "sessions", DAY, ZONE)
    assert len(rows) == 1
    assert rows[0]["is_bot"] is True
    assert all(rows[0][name] == 0 for name in SESSION_COUNTS)


def test_landing_normalization_combines_across_pages() -> None:
    items = [
        landing(landing_page_path=f"/products/Case?variant={i}") for i in range(5000)
    ]
    fake = Reports(
        [page(items), page([landing(landing_page_path="/products/Case#end")])]
    )
    rows = report_rows(fake.client, "landing_pages", DAY, ZONE)
    assert len(rows) == 1
    assert rows[0]["landing_page_path"] == "/products/Case"
    assert all(rows[0][name] == 5001 for name in LANDING_COUNTS)
    query = str(as_object(fake.calls[0]["variables"], "variables")["query"])
    for group in (
        "day",
        "landing_page_type",
        "landing_page_path",
        "human_or_bot_session",
    ):
        assert f"{group} ASC" in query


def test_report_shop_requires_reports_scope() -> None:
    data = facts()
    data["currentAppInstallation"] = {"accessScopes": [{"handle": "read_orders"}]}
    with pytest.raises(ShopifyIngestionError, match="read_reports"):
        report_shop(Reports([{"data": data}]).client)


def cost(sale: object, amount: object = "4.50") -> JsonObject:
    return {"sale_id": sale, "cost_of_goods_sold": amount}


def test_costs_keep_each_product_sale_that_has_a_recorded_cost() -> None:
    """Shopify records an item's cost when it sells; a sale without one has
    no row, which is not a cost of zero."""
    fake = Reports([page([cost("11"), cost("12", None), cost("13", "0.00")])])

    rows = report_rows(fake.client, "costs", DAY, ZONE)

    assert rows == [
        {"day": DAY, "sale_id": "gid://shopify/Sale/11", "cost": Decimal("4.50")},
        {"day": DAY, "sale_id": "gid://shopify/Sale/13", "cost": Decimal("0.00")},
    ]
    assert as_object(fake.calls[0]["variables"], "variables")["query"] == (
        "FROM sales SHOW cost_of_goods_sold WHERE line_type = 'product' "
        "GROUP BY sale_id SINCE 2026-11-01 UNTIL 2026-11-01 "
        "ORDER BY sale_id ASC LIMIT 5000 OFFSET 0"
    )


def test_costs_read_every_page() -> None:
    first = [cost(str(number)) for number in range(5000)]
    fake = Reports([page(first), page([cost("5000")])])

    rows = report_rows(fake.client, "costs", DAY, ZONE)

    assert len(rows) == 5001
    query = str(as_object(fake.calls[1]["variables"], "variables")["query"])
    assert query.endswith("LIMIT 5000 OFFSET 5000")


@pytest.mark.parametrize(
    "items",
    [
        [cost("gid://shopify/Sale/11")],
        [cost(11)],
        [cost("11", 4.5)],
        [cost("11"), cost("11")],
    ],
    ids=["sale-not-a-number", "sale-not-text", "cost-not-exact", "sale-twice"],
)
def test_costs_that_break_the_contract_fail(items: list[JsonObject]) -> None:
    fake = Reports([page(items)])

    with pytest.raises(ShopifyIngestionError):
        _ = report_rows(fake.client, "costs", DAY, ZONE)


def test_the_shop_currency_is_read_for_costs() -> None:
    fake = Reports([{"data": {"shop": {"currencyCode": "USD"}}}])

    assert shop_currency(fake.client) == "USD"
