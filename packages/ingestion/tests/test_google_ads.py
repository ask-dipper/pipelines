"""Google Ads reads one window of report days and every snapshot table,
against an offline fake of REST v26 behind dlt's own HTTP session."""

import json
import re
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import dagster as dg
import pytest
from google.oauth2.credentials import Credentials
from requests import PreparedRequest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.google_ads import source
from analytics_ingestion.google_ads.source import (
    ENTITIES,
    LATE_DAYS,
    REPORTS,
    TABLES,
    GoogleAdsError,
    days,
    windowed,
)
from analytics_ingestion.kit.google import (
    service_account_credentials as real_credentials,
)
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import Metadata, load
from tests.client_files import attach_only, client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import CUSTOMER, SETTINGS, write_settings

build_definitions = for_source("google_ads")
HOST = "googleads.googleapis.com"
NOT_A_KEY = {"private_key": "not a key"}
NOT_APPROVED = "CLOUD_PROJECT_NOT_APPROVED_FOR_PRODUCTION"
START = datetime(2026, 11, 1, tzinfo=UTC)
END = datetime(2026, 11, 4, tzinfo=UTC)
MANAGER = "9876543210"
ACCESS_TOKEN = "fixture-access-token"
SEARCH = f"/v26/customers/{CUSTOMER}/googleAds:search"
DATABASE = "state/google_ads/local/google_ads.duckdb"
Row = dict[str, object]
Report = Callable[[str, date, date], list[Row]]
BETWEEN = re.compile(r"segments\.date BETWEEN '(\S+)' AND '(\S+)'")
FROM = re.compile(r"\bFROM (\w+)")
# Fields Google refuses to select from a resource, as it answers live.
PROHIBITED = {"shopping_performance_view": ("metrics.view_through_conversions",)}


def failure(status: str, code: tuple[str, str], message: str) -> str:
    """Google's error body, with one GoogleAdsFailure detail."""
    kind, name = code
    error = {"errorCode": {kind: name}, "message": message}
    detail = {"errors": [error], "requestId": "fixture-request"}
    return json.dumps(
        {"error": {"status": status, "message": status.lower(), "details": [detail]}}
    )


DENIED = failure(
    "PERMISSION_DENIED",
    ("authorizationError", NOT_APPROVED),
    "The Cloud project only has Test access.",
)
REFUSED = failure(
    "INVALID_ARGUMENT",
    ("queryError", "PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE"),
    "Cannot select or filter on the given metric.",
)


def nothing(_resource: str, _start: date, _end: date) -> list[Row]:
    return []


@dataclass
class GoogleAds:
    """Answers v26 ``googleAds:search`` POSTs from in-memory rows, ``page_size``
    rows a page; ``statuses`` answer the first requests, then 200. ``denied``
    fails every request with Google's permission error."""

    entities: dict[str, list[Row]] = field(default_factory=dict)
    report: Report = nothing
    page_size: int = 2
    statuses: list[int] = field(default_factory=list)
    denied: bool = False
    requests: list[PreparedRequest] = field(default_factory=list)
    timeouts: list[object] = field(default_factory=list)

    def install(self, adapter: ThrottledAdapter) -> "GoogleAds":
        self.timeouts = adapter(HOST, self.answer, self.status)
        return self

    def status(self, request: PreparedRequest) -> int:
        self.requests.append(request)
        if self.denied:
            return 403
        if refused(request):
            return 400
        return self.statuses.pop(0) if self.statuses else 200

    def answer(self, request: PreparedRequest) -> str:
        if self.denied:
            return DENIED
        if refused(request):
            return REFUSED
        body = body_of(request)
        query = str(body["query"])
        found = FROM.search(query)
        assert found is not None, query
        window = BETWEEN.search(query)
        rows = (
            self.report(
                found.group(1),
                date.fromisoformat(window.group(1)),
                date.fromisoformat(window.group(2)),
            )
            if window
            else self.entities.get(found.group(1), [])
        )
        offset = int(str(body.get("pageToken") or 0))
        page = rows[offset : offset + self.page_size]
        answer: dict[str, object] = {"fieldMask": "fixture", "requestId": "fixture"}
        if page:
            # Google omits ``results`` from an empty page.
            answer["results"] = page
        if offset + self.page_size < len(rows):
            answer["nextPageToken"] = str(offset + self.page_size)
        return json.dumps(answer)

    def queries(self) -> list[str]:
        return [str(body_of(r)["query"]) for r in self.requests]

    def windows(self, resource: str) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        for request in self.requests:
            body = body_of(request)
            query = str(body["query"])
            window = BETWEEN.search(query)
            if f"FROM {resource} " in query and window and "pageToken" not in body:
                found.append((window.group(1), window.group(2)))
        return found

    def resources(self) -> set[str]:
        return {
            found.group(1) for query in self.queries() if (found := FROM.search(query))
        }


def refused(request: PreparedRequest) -> bool:
    """Whether the query selects a field its resource refuses."""
    query = str(body_of(request)["query"])
    found = FROM.search(query)
    banned = PROHIBITED.get(found.group(1) if found else "", ())
    return any(field in query for field in banned)


def body_of(request: PreparedRequest) -> dict[str, object]:
    raw = cast(bytes, request.body or b"{}")
    return cast(dict[str, object], json.loads(raw))


def campaign(campaign_id: str, status: str = "ENABLED") -> Row:
    return {
        "campaign": {
            "resourceName": f"customers/{CUSTOMER}/campaigns/{campaign_id}",
            "id": campaign_id,
            "name": f"Campaign {campaign_id}",
            "status": status,
            "advertisingChannelType": "PERFORMANCE_MAX",
        },
        "campaignBudget": {"amountMicros": "50000000"},
    }


def ad(ad_group_id: str, ad_id: str) -> Row:
    return {
        "campaign": {"id": "1"},
        "adGroup": {"id": ad_group_id},
        "adGroupAd": {
            "status": "ENABLED",
            "ad": {
                "id": ad_id,
                "type": "RESPONSIVE_SEARCH_AD",
                "finalUrls": ["https://example.com/a", "https://example.com/b"],
            },
            "policySummary": {"approvalStatus": "APPROVED"},
        },
    }


def metrics(cost: str) -> Row:
    return {
        "impressions": "100",
        "clicks": "3",
        "costMicros": cost,
        "conversions": 1.5,
        "conversionsValue": 42.25,
    }


def daily(*campaigns: str, cost: str = "1500000") -> Report:
    """One campaign_daily row per campaign per day of every requested range."""

    def report(resource: str, start: date, end: date) -> list[Row]:
        if resource != "campaign":
            return []
        span = [start + timedelta(days=n) for n in range((end - start).days + 1)]
        return [
            {
                "campaign": {"id": c},
                "segments": {"date": day.isoformat()},
                "metrics": metrics(cost),
            }
            for day in span
            for c in campaigns
        ]

    return report


def token() -> Credentials:
    """An unexpiring access token, so tests never reach Google's token endpoint."""
    return Credentials(token=ACCESS_TOKEN)


def fake_credentials(*_: object) -> Credentials:
    return token()


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
    monkeypatch.setattr(source, "service_account_credentials", fake_credentials)
    return write_settings(tmp_path)


def read(
    env: dict[str, str],
    window: tuple[datetime, datetime] = (START, END),
    tables: Collection[str] | None = None,
    time_zone: str = "UTC",
) -> Metadata:
    return load(windowed(time_zone), env, window, tables)


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_every_snapshot_table_and_each_reports_days(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    google = GoogleAds(
        entities={
            "customer": [
                {
                    "customer": {
                        "id": CUSTOMER,
                        "currencyCode": "USD",
                        "timeZone": "America/New_York",
                    }
                }
            ],
            "campaign": [campaign("1"), campaign("2"), campaign("3", "REMOVED")],
            "ad_group": [{"adGroup": {"id": "11"}, "campaign": {"id": "1"}}],
            "ad_group_ad": [ad("11", "111")],
        },
        report=daily("1"),
    ).install(throttled_adapter)

    report = read(env)

    assert report["customer_rows"] == 1
    assert report["campaigns_rows"] == 3
    assert report["ad_groups_rows"] == 1
    assert report["ads_rows"] == 1
    # 1 to 4 November, end excluded, is three days.
    assert report["campaign_daily_rows"] == 3
    for query in REPORTS.values():
        assert google.windows(query.resource) == [("2026-11-01", "2026-11-03")]
    first = google.requests[0]
    assert first.method == "POST"
    assert urlsplit(first.url or "").hostname == HOST
    assert urlsplit(first.url or "").path == SEARCH
    assert first.headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    # Google retired developer tokens; access comes from the Cloud project.
    assert "developer-token" not in first.headers
    assert "login-customer-id" not in first.headers
    # Removed campaigns load with their status; three rows span two pages.
    assert rows(
        tmp_path,
        "select customer_id, campaign_id, status, budget_amount_micros "
        "from raw_google_ads.campaigns order by campaign_id",
    ) == [
        (CUSTOMER, "1", "ENABLED", "50000000"),
        (CUSTOMER, "2", "ENABLED", "50000000"),
        (CUSTOMER, "3", "REMOVED", "50000000"),
    ]
    assert rows(
        tmp_path,
        "select campaign_id, date, cost_micros, conversions, conversions_value, "
        "all_conversions from raw_google_ads.campaign_daily order by date limit 1",
    ) == [("1", "2026-11-01", "1500000", "1.5", "42.25", None)]


def test_the_manifest_has_snapshot_entities_and_reports_windowed_on_date() -> None:
    manifest = {table.name: table for table in TABLES}
    assert set(manifest) == {*ENTITIES, *REPORTS}
    for name in ENTITIES:
        assert manifest[name].window_field is None, name
    for name, query in REPORTS.items():
        assert manifest[name].window_field == "date", name
        assert manifest[name].primary_key == query.key
        assert query.key[-1] == "date"
    assert manifest["ads"].primary_key == ("ad_group_id", "ad_id")


@pytest.mark.parametrize(
    ("start", "end", "zone", "expected"),
    [
        # A day partition in Los Angeles is that one day.
        (
            datetime(2026, 11, 20, 8, tzinfo=UTC),
            datetime(2026, 11, 21, 8, tzinfo=UTC),
            "America/Los_Angeles",
            (date(2026, 11, 20), date(2026, 11, 20)),
        ),
        # Today, read up to the run's start, is today.
        (
            datetime(2026, 11, 20, 8, tzinfo=UTC),
            datetime(2026, 11, 20, 17, 30, tzinfo=UTC),
            "America/Los_Angeles",
            (date(2026, 11, 20), date(2026, 11, 20)),
        ),
        # 03:00 UTC on 21 November is still 20 November in Los Angeles.
        (
            datetime(2026, 11, 20, 3, tzinfo=UTC),
            datetime(2026, 11, 21, 3, tzinfo=UTC),
            "America/Los_Angeles",
            (date(2026, 11, 19), date(2026, 11, 20)),
        ),
    ],
)
def test_a_window_reads_the_days_it_touches_in_the_time_zone(
    start: datetime, end: datetime, zone: str, expected: tuple[date, date]
) -> None:
    assert days(start, end, zone) == expected


def test_only_the_tables_asked_for_are_read(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    google = GoogleAds(report=daily("1")).install(throttled_adapter)

    report = read(env, tables=["campaign_daily"])

    assert google.resources() == {"campaign"}
    assert google.windows("campaign") == [("2026-11-01", "2026-11-03")]
    assert report["campaign_daily_rows"] == 3
    assert "campaigns_rows" not in report


def test_reading_a_window_again_replaces_its_days_and_the_snapshots(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    google = GoogleAds(
        entities={"campaign": [campaign("1"), campaign("2")]},
        report=daily("1", "2"),
    ).install(throttled_adapter)
    _ = read(env)

    google.entities = {"campaign": [campaign("1", "PAUSED")]}
    google.report = daily("1", "2", cost="2000000")
    _ = read(env)

    assert rows(
        tmp_path,
        "select count(*), count(distinct (campaign_id, date)), "
        "count(*) filter (where cost_micros = '2000000') "
        "from raw_google_ads.campaign_daily",
    ) == [(6, 6, 6)]
    # A snapshot is the account as of the last read.
    assert rows(
        tmp_path, "select campaign_id, status from raw_google_ads.campaigns"
    ) == [("1", "PAUSED")]


def test_nested_lists_and_omitted_fields_are_kept_as_text(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = GoogleAds(entities={"ad_group_ad": [ad("11", "111"), ad("12", "111")]}).install(
        throttled_adapter
    )
    _ = read(env)
    # An ad ID is unique only within its ad group.
    urls = '["https://example.com/a", "https://example.com/b"]'
    assert rows(
        tmp_path,
        "select ad_group_id, ad_id, final_urls, approval_status, ad_name "
        "from raw_google_ads.ads order by ad_group_id",
    ) == [("11", "111", urls, "APPROVED", None), ("12", "111", urls, "APPROVED", None)]
    columns = {
        str(name): str(kind)
        for name, kind in rows(
            tmp_path,
            "select column_name, data_type from information_schema.columns "
            "where table_schema = 'raw_google_ads' and table_name = 'ads'",
        )
    }
    assert columns["final_urls"] == "VARCHAR"
    assert "resource_name" not in columns


def test_every_report_selects_its_key_and_metrics(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    def report(resource: str, start: date, _end: date) -> list[Row]:
        day = {"date": start.isoformat()}
        common: Row = {"segments": day, "metrics": metrics("10")}
        answers: dict[str, list[Row]] = {
            "ad_group_ad": [
                {**common, "adGroup": {"id": "11"}, "adGroupAd": {"ad": {"id": "111"}}}
            ],
            "shopping_performance_view": [
                {
                    "campaign": {"id": "1"},
                    "segments": {**day, "productItemId": "sku-1"},
                    "metrics": metrics("10"),
                }
            ],
            "keyword_view": [
                {
                    **common,
                    "adGroup": {"id": "11"},
                    "adGroupCriterion": {
                        "criterionId": "77",
                        "keyword": {"text": "wool blanket", "matchType": "PHRASE"},
                    },
                }
            ],
            "geographic_view": [
                {
                    **common,
                    "campaign": {"id": "1"},
                    "geographicView": {
                        "countryCriterionId": "2840",
                        "locationType": "LOCATION_OF_PRESENCE",
                    },
                }
            ],
        }
        return answers.get(resource, [])

    google = GoogleAds(report=report).install(throttled_adapter)
    result = read(env)

    for name in ("ad_daily", "shopping_product_daily", "keyword_daily", "geo_daily"):
        assert result[f"{name}_rows"] == 1, name
    for query in google.queries():
        if "segments.date BETWEEN" in query:
            assert "metrics.cost_micros" in query
            shopping = "FROM shopping_performance_view" in query
            assert ("metrics.view_through_conversions" in query) != shopping
    assert rows(
        tmp_path,
        "select product_item_id, cost_micros "
        "from raw_google_ads.shopping_product_daily",
    ) == [("sku-1", "10")]
    assert rows(
        tmp_path,
        "select criterion_id, keyword_text, match_type "
        "from raw_google_ads.keyword_daily",
    ) == [("77", "wool blanket", "PHRASE")]
    assert rows(
        tmp_path,
        "select country_criterion_id, location_type from raw_google_ads.geo_daily",
    ) == [("2840", "LOCATION_OF_PRESENCE")]


def test_a_failed_request_fails_the_load_with_googles_reason(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = GoogleAds(denied=True).install(throttled_adapter)

    with pytest.raises(Exception, match="PERMISSION_DENIED") as error:
        _ = read(env)

    causes: list[BaseException] = []
    cause: BaseException | None = error.value
    while cause is not None:
        causes.append(cause)
        cause = cause.__cause__ or cause.__context__
    assert any(isinstance(c, GoogleAdsError) for c in causes)
    # Google's detail names the cause the top-level message hides.
    assert f"authorizationError={NOT_APPROVED}" in str(error.value)
    assert "only has Test access" in str(error.value)
    assert "request fixture-request" in str(error.value)
    assert ACCESS_TOKEN not in str(error.value)


def test_a_row_without_a_key_fails_the_load_before_anything_is_saved(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    def keyless(resource: str, start: date, end: date) -> list[Row]:
        found = daily("1")(resource, start, end)
        if found:
            del found[-1]["campaign"]
        return found

    google = GoogleAds(report=keyless).install(throttled_adapter)
    with pytest.raises(Exception, match="campaign_daily row has no campaign_id"):
        _ = read(env)

    # Nothing is left to block the next load.
    assert not attach_only(tmp_path / "state/google_ads/local").has_pending_data
    google.report = daily("1")
    assert read(env)["campaign_daily_rows"] == 3


def test_a_manager_login_is_sent_when_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, throttled_adapter: ThrottledAdapter
) -> None:
    monkeypatch.setattr(source, "service_account_credentials", fake_credentials)
    settings = {**SETTINGS["google_ads"], "login_customer_id": MANAGER}
    env = write_settings(tmp_path, {"google_ads": settings})
    google = GoogleAds().install(throttled_adapter)

    _ = read(env)

    assert google.requests[0].headers["login-customer-id"] == MANAGER


def test_rate_limits_are_retried_with_a_timeout(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    google = GoogleAds(statuses=[429]).install(throttled_adapter)

    report = read(env)

    assert report["campaigns_rows"] == 0
    # One retry, then four snapshot tables and five reports.
    assert len(google.timeouts) == 10
    assert all(timeout is not None for timeout in google.timeouts)


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"customer_id": "123-456-7890", "service_account": {}}, "customer_id"),
        (
            {"customer_id": CUSTOMER, "login_customer_id": "x", "service_account": {}},
            "login_customer_id",
        ),
        ({"customer_id": CUSTOMER}, "service_account"),
        ({"customer_id": CUSTOMER, "service_account": NOT_A_KEY}, "service_account"),
    ],
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    settings: dict[str, object],
    message: str,
) -> None:
    # This test reads the service account for real.
    assert source.service_account_credentials is real_credentials
    google = GoogleAds().install(throttled_adapter)
    env = write_settings(tmp_path, {"google_ads": settings})

    with pytest.raises(ValueError, match=rf"google_ads\.json.*{message}") as error:
        _ = read(env)

    assert "not a key" not in str(error.value)
    assert not google.requests


def test_every_table_and_column_is_described_even_when_empty(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = GoogleAds(entities={"campaign": [campaign("1")]}).install(throttled_adapter)

    _ = read(env)

    # Tables without rows still exist, so staging can read an empty account.
    assert rows(
        tmp_path,
        "select count(*) from information_schema.tables "
        "where table_schema = 'raw_google_ads' and table_name not like '_dlt%'",
    ) == [(len(TABLES),)]
    tables = attach_only(tmp_path / "state/google_ads/local").default_schema
    for table in tables.data_tables():
        assert str(table.get("description", "")).strip(), table.get("name")
        for name, column in table.get("columns", {}).items():
            if not name.startswith("_dlt_"):
                assert str(column.get("description", "")).strip(), name


SCHEDULED = """
sources:
  google_ads:
    history_start: "2026-01-01"
    schedule: {refresh: daily}
"""


def test_the_reference_consumer_has_one_asset_per_table_and_rereads_late_days(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env: dict[str, str],
    throttled_adapter: ThrottledAdapter,
) -> None:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    google = GoogleAds(report=daily("1")).install(throttled_adapter)
    defs = build_definitions(client(monkeypatch, tmp_path, SCHEDULED), env)

    with dg.instance_for_test() as instance:
        result = defs.resolve_job_def("google_ads_load").execute_in_process(
            instance=instance,
            tags={RANGE_START: "2026-11-01", RANGE_END: "2026-11-02"},
        )
        loaded = {
            event.asset_key: event.materialization.metadata["dagster/row_count"].value
            for event in result.get_asset_materialization_events()
        }
        [schedule] = list(defs.schedules or [])
        assert isinstance(schedule, dg.ScheduleDefinition)
        with dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 11, 20, 1, tzinfo=UTC),
        ) as context:
            data = schedule.evaluate_tick(context)

    keys = {dg.AssetKey(["raw", "google_ads", table.name]) for table in TABLES}
    assert set(loaded) == keys
    assert loaded[dg.AssetKey(["raw", "google_ads", "campaign_daily"])] == 2
    assert google.windows("campaign") == [("2026-11-01", "2026-11-02")]
    assert schedule.name == "google_ads_refresh_schedule"
    [request] = data.run_requests or []
    today = date(2026, 11, 20)
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        (today - timedelta(days=LATE_DAYS)).isoformat(),
        today.isoformat(),
    )


def test_an_unlisted_source_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    config = client(monkeypatch, tmp_path, "sources:\n  shopify_products:\n")
    assert build_definitions(config, env).assets is None
