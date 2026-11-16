"""Google Ads through dlt's REST client, against an offline fake of REST v26."""

import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import dagster as dg
import dlt
import duckdb
import pytest
import requests
from google.oauth2.credentials import Credentials
from requests.adapters import HTTPAdapter
from requests.hooks import dispatch_hook

from analytics_ingestion.defs.google_ads import build_definitions
from analytics_ingestion.google_ads.source import (
    ENTITIES,
    REPORTS,
    GoogleAdsError,
    load_google_ads,
)
from tests.client_files import client, listing, write_client

NOW = datetime(2026, 11, 20, 9, 30, tzinfo=UTC)
CUSTOMER = "1234567890"
MANAGER = "9876543210"
DEVELOPER_TOKEN = "fixture-developer-token"
ACCESS_TOKEN = "fixture-access-token"
SEARCH = f"/v26/customers/{CUSTOMER}/googleAds:search"
Row = dict[str, object]
Report = Callable[[str, date, date], list[Row]]
BETWEEN = re.compile(r"segments\.date BETWEEN '(\S+)' AND '(\S+)'")
FROM = re.compile(r"\bFROM (\w+)")


def nothing(_resource: str, _start: date, _end: date) -> list[Row]:
    return []


class GoogleAds(requests.Session):
    """Answers v26 ``googleAds:search`` POSTs from in-memory rows, ``page_size``
    rows a page; ``status`` fails every request with Google's error body."""

    def __init__(
        self,
        entities: dict[str, list[Row]] | None = None,
        report: Report | None = None,
        page_size: int = 2,
        status: int = 200,
    ) -> None:
        super().__init__()
        self.entities = entities or {}
        self.report: Report = report or nothing
        self.page_size = page_size
        self.status = status
        self.requests: list[requests.PreparedRequest] = []

    def send(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, request: requests.PreparedRequest, **_: object
    ) -> requests.Response:
        self.requests.append(request)
        body = body_of(request)
        query = str(body["query"])
        found = FROM.search(query)
        assert found is not None, query
        resource = found.group(1)
        window = BETWEEN.search(query)
        rows = (
            self.report(
                resource,
                date.fromisoformat(window.group(1)),
                date.fromisoformat(window.group(2)),
            )
            if window
            else self.entities.get(resource, [])
        )
        offset = int(str(body.get("pageToken") or 0))
        page = rows[offset : offset + self.page_size]
        answer: dict[str, object] = {"fieldMask": "fixture", "requestId": "fixture"}
        if page:
            # Google omits ``results`` from an empty page.
            answer["results"] = page
        if offset + self.page_size < len(rows):
            answer["nextPageToken"] = str(offset + self.page_size)
        if self.status != 200:
            answer = {
                "error": {
                    "code": self.status,
                    "message": "The caller does not have permission",
                    "status": "PERMISSION_DENIED",
                    "details": [
                        {
                            "@type": "type.googleapis.com/google.ads.googleads"
                            ".v26.errors.GoogleAdsFailure",
                            "errors": [
                                {
                                    "errorCode": {
                                        "authorizationError": (
                                            "DEVELOPER_TOKEN_NOT_APPROVED"
                                        )
                                    },
                                    "message": "The developer token is only "
                                    "approved for use with test accounts.",
                                }
                            ],
                            "requestId": "fixture-request",
                        }
                    ],
                }
            }
        response = requests.Response()
        response.status_code = self.status
        response.request = request
        response.url = request.url or ""
        response._content = json.dumps(answer).encode()  # pyright: ignore[reportPrivateUsage]
        # requests.Session.send runs response hooks; so does this fake.
        return dispatch_hook("response", request.hooks, response)  # pyright: ignore[reportUnknownVariableType]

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


def body_of(request: requests.PreparedRequest) -> dict[str, object]:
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
        days = [start + timedelta(days=n) for n in range((end - start).days + 1)]
        return [
            {
                "campaign": {"id": c},
                "segments": {"date": day.isoformat()},
                "metrics": metrics(cost),
            }
            for day in days
            for c in campaigns
        ]

    return report


def environment(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    body: str = "sources:\n  google_ads:\n",
    settings: dict[str, object] | None = None,
) -> dict[str, str]:
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / "google_ads.json").write_text(
        json.dumps(
            settings
            or {
                "developer_token": DEVELOPER_TOKEN,
                "customer_id": CUSTOMER,
                "service_account": {"type": "service_account"},
            }
        )
    )
    _ = client(monkeypatch, root, body)
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
        "ANALYTICS_CLIENT_CONFIG": str(root / "client.yaml"),
    }


def token() -> Credentials:
    """An unexpiring access token, so tests never reach Google's token endpoint."""
    return Credentials(token=ACCESS_TOKEN)


SCHEDULED = """
sources:
  google_ads:
    schedule: {start: "2026-01-01T00:00:00Z"}
"""


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    raw = root / "state/google_ads/local/google_ads.duckdb"
    with duckdb.connect(str(raw), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def test_reads_every_entity_page_and_the_recent_reports(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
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
    )

    report = load_google_ads(
        environment(monkeypatch, tmp_path), session=google, credentials=token(), now=NOW
    )

    assert report["customer_rows"] == 1
    assert report["campaigns_rows"] == 3
    assert report["ad_groups_rows"] == 1
    assert report["ads_rows"] == 1
    # Without a schedule the first run reads the lookback window up to today.
    assert (report["campaign_daily_from"], report["campaign_daily_through"]) == (
        "2026-10-21",
        "2026-11-20",
    )
    assert report["campaign_daily_rows"] == 31
    for name in REPORTS:
        assert google.windows(REPORTS[name].resource) == [("2026-10-21", "2026-11-20")]
    first = google.requests[0]
    assert first.method == "POST"
    assert urlsplit(first.url or "").hostname == "googleads.googleapis.com"
    assert urlsplit(first.url or "").path == SEARCH
    assert first.headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert first.headers["developer-token"] == DEVELOPER_TOKEN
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
    ) == [("1", "2026-10-21", "1500000", "1.5", "42.25", None)]


def test_nested_lists_and_omitted_fields_are_kept_as_text(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    google = GoogleAds(entities={"ad_group_ad": [ad("11", "111"), ad("12", "111")]})
    _ = load_google_ads(
        environment(monkeypatch, tmp_path), session=google, credentials=token(), now=NOW
    )
    # An ad ID is unique only within its ad group.
    assert rows(
        tmp_path,
        "select ad_group_id, ad_id, final_urls, approval_status, ad_name "
        "from raw_google_ads.ads order by ad_group_id",
    ) == [
        (
            "11",
            "111",
            '["https://example.com/a", "https://example.com/b"]',
            "APPROVED",
            None,
        ),
        (
            "12",
            "111",
            '["https://example.com/a", "https://example.com/b"]',
            "APPROVED",
            None,
        ),
    ]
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
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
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

    google = GoogleAds(report=report)
    result = load_google_ads(
        environment(monkeypatch, tmp_path), session=google, credentials=token(), now=NOW
    )

    for name in ("ad_daily", "shopping_product_daily", "keyword_daily", "geo_daily"):
        assert result[f"{name}_rows"] == 1, name
    for query in google.queries():
        if "segments.date BETWEEN" in query:
            assert "metrics.cost_micros" in query
            assert "metrics.view_through_conversions" in query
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


def test_first_scheduled_run_starts_at_schedule_start_and_catches_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path, SCHEDULED)

    report = load_google_ads(env, session=GoogleAds(), credentials=token(), now=NOW)

    # 180 days from 2026-01-01; the rest waits for the next run.
    assert (report["campaign_daily_from"], report["campaign_daily_through"]) == (
        "2026-01-01",
        "2026-06-29",
    )
    report = load_google_ads(env, session=GoogleAds(), credentials=token(), now=NOW)
    assert (report["campaign_daily_from"], report["campaign_daily_through"]) == (
        "2026-05-30",
        "2026-11-20",
    )


def test_reruns_update_recent_days_without_duplicates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_google_ads(
        env, session=GoogleAds(report=daily("1", "2")), credentials=token(), now=NOW
    )
    later = NOW + timedelta(days=1)
    report = load_google_ads(
        env,
        session=GoogleAds(report=daily("1", "2", cost="2000000")),
        credentials=token(),
        now=later,
    )
    # The next run re-reads the lookback before the last covered day.
    assert (report["campaign_daily_from"], report["campaign_daily_through"]) == (
        "2026-10-21",
        "2026-11-21",
    )
    assert rows(
        tmp_path,
        "select count(*), count(distinct (campaign_id, date)), "
        "count(*) filter (where cost_micros = '2000000') "
        "from raw_google_ads.campaign_daily",
    ) == [(64, 64, 64)]


def test_a_failed_request_fails_the_run_and_the_next_run_repeats_the_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_google_ads(env, session=GoogleAds(), credentials=token(), now=NOW)
    later = NOW + timedelta(days=3)
    with pytest.raises(Exception, match="PERMISSION_DENIED") as error:
        _ = load_google_ads(
            env, session=GoogleAds(status=403), credentials=token(), now=later
        )
    causes: list[BaseException] = []
    cause: BaseException | None = error.value
    while cause is not None:
        causes.append(cause)
        cause = cause.__cause__ or cause.__context__
    assert any(isinstance(c, GoogleAdsError) for c in causes)
    # Google's detail names the cause the top-level message hides.
    assert "authorizationError=DEVELOPER_TOKEN_NOT_APPROVED" in str(error.value)
    assert "only approved for use with test accounts" in str(error.value)
    assert "request fixture-request" in str(error.value)
    assert ACCESS_TOKEN not in str(error.value)
    assert DEVELOPER_TOKEN not in str(error.value)
    report = load_google_ads(env, session=GoogleAds(), credentials=token(), now=later)
    assert report["campaign_daily_from"] == "2026-10-21"


def test_a_row_without_a_key_fails_the_run_before_anything_is_saved(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_google_ads(
        env, session=GoogleAds(report=daily("1")), credentials=token(), now=NOW
    )

    def keyless(resource: str, start: date, end: date) -> list[Row]:
        found = daily("1")(resource, start, end)
        if found:
            del found[-1]["campaign"]
        return found

    later = NOW + timedelta(days=3)
    with pytest.raises(Exception, match="campaign_daily row has no campaign_id"):
        _ = load_google_ads(
            env, session=GoogleAds(report=keyless), credentials=token(), now=later
        )
    pipeline = dlt.attach(
        "google_ads", pipelines_dir=str(tmp_path / "state/google_ads/local")
    )
    # Nothing is left to block the next run, and it repeats the window.
    assert not pipeline.has_pending_data
    report = load_google_ads(
        env, session=GoogleAds(report=daily("1")), credentials=token(), now=later
    )
    assert report["campaign_daily_from"] == "2026-10-21"


def test_a_failed_load_is_finished_by_the_next_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from dlt.common.destination.exceptions import DestinationTerminalException
    from dlt.destinations.insert_job_client import InsertValuesLoadJob

    env = environment(monkeypatch, tmp_path)
    _ = load_google_ads(
        env, session=GoogleAds(report=daily("1")), credentials=token(), now=NOW
    )
    original = InsertValuesLoadJob.run

    def fail(job: InsertValuesLoadJob) -> None:
        if job.load_table_name == "campaign_daily":
            raise DestinationTerminalException("fixture failed destination job")
        original(job)

    later = NOW + timedelta(days=3)
    with monkeypatch.context() as patch:
        patch.setattr(InsertValuesLoadJob, "run", fail)
        with pytest.raises(Exception, match="fixture failed destination job|failed"):
            _ = load_google_ads(
                env,
                session=GoogleAds(report=daily("1", cost="2000000")),
                credentials=token(),
                now=later,
            )
    pipeline = dlt.attach(
        "google_ads", pipelines_dir=str(tmp_path / "state/google_ads/local")
    )
    assert pipeline.has_pending_data

    google = GoogleAds(report=daily("1", cost="3000000"))
    report = load_google_ads(env, session=google, credentials=token(), now=later)

    # The pending package loaded first, with its covered day, so this run
    # re-reads the lookback before 2026-11-23 and has every day once.
    assert report["campaign_daily_from"] == "2026-10-24"
    assert rows(
        tmp_path,
        "select min(date), max(date), count(*), count(distinct date), "
        "count(*) filter (where cost_micros = '2000000') "
        "from raw_google_ads.campaign_daily",
    ) == [("2026-10-21", "2026-11-23", 34, 34, 3)]


def test_reports_never_read_before_the_schedule_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recent = 'sources:\n  google_ads:\n    schedule: {start: "2026-11-10T00:00:00Z"}\n'
    env = environment(monkeypatch, tmp_path, recent)
    _ = load_google_ads(env, session=GoogleAds(), credentials=token(), now=NOW)
    google = GoogleAds()
    report = load_google_ads(
        env, session=google, credentials=token(), now=NOW + timedelta(days=1)
    )
    assert google.windows("campaign") == [("2026-11-10", "2026-11-21")]
    assert report["campaign_daily_from"] == "2026-11-10"


def test_a_future_schedule_start_reads_no_report_and_keeps_its_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    future = 'sources:\n  google_ads:\n    schedule: {start: "2027-01-01T00:00:00Z"}\n'
    env = environment(monkeypatch, tmp_path, future)
    google = GoogleAds()
    report = load_google_ads(env, session=google, credentials=token(), now=NOW)
    assert google.windows("campaign") == []
    assert "campaign_daily_from" not in report
    assert report["customer_rows"] == 0
    google = GoogleAds()
    report = load_google_ads(
        env, session=google, credentials=token(), now=datetime(2027, 1, 2, tzinfo=UTC)
    )
    assert google.windows("campaign") == [("2027-01-01", "2027-01-02")]


def test_a_manager_login_is_sent_when_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings: dict[str, object] = {
        "developer_token": DEVELOPER_TOKEN,
        "customer_id": CUSTOMER,
        "login_customer_id": MANAGER,
        "service_account": {"type": "service_account"},
    }
    google = GoogleAds()
    _ = load_google_ads(
        environment(monkeypatch, tmp_path, settings=settings),
        session=google,
        credentials=token(),
        now=NOW,
    )
    assert google.requests[0].headers["login-customer-id"] == MANAGER


def test_live_requests_retry_rate_limits_with_a_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Without an injected session, dlt's own session retries and times out."""
    env = environment(monkeypatch, tmp_path)
    statuses = [429]
    timeouts: list[object] = []

    def send(
        _: HTTPAdapter, request: requests.PreparedRequest, **kwargs: object
    ) -> requests.Response:
        response = requests.Response()
        if urlsplit(request.url or "").hostname != "googleads.googleapis.com":
            response.status_code = 204  # dlt telemetry, not the source.
            return response
        timeouts.append(kwargs.get("timeout"))
        response.status_code = statuses.pop(0) if statuses else 200
        response.headers["Retry-After"] = "0"
        response.request = request
        response.url = request.url or ""
        response._content = b'{"fieldMask": "fixture"}'  # pyright: ignore[reportPrivateUsage]
        return response

    monkeypatch.setattr(HTTPAdapter, "send", send)

    report = load_google_ads(env, credentials=token(), now=NOW)

    assert report["campaigns_rows"] == 0
    # One retry, then four entities and five reports.
    assert len(timeouts) == 10
    assert all(timeout is not None for timeout in timeouts)


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"customer_id": CUSTOMER, "service_account": {}}, "developer_token"),
        (
            {
                "developer_token": DEVELOPER_TOKEN,
                "customer_id": "123-456-7890",
                "service_account": {},
            },
            "customer_id",
        ),
        (
            {
                "developer_token": DEVELOPER_TOKEN,
                "customer_id": CUSTOMER,
                "login_customer_id": "manager",
                "service_account": {},
            },
            "login_customer_id",
        ),
        (
            {"developer_token": DEVELOPER_TOKEN, "customer_id": CUSTOMER},
            "service_account",
        ),
        (
            {
                "developer_token": DEVELOPER_TOKEN,
                "customer_id": CUSTOMER,
                "service_account": {"private_key": "not a key"},
            },
            "service_account",
        ),
    ],
)
def test_settings_are_checked_before_any_request(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    settings: dict[str, object],
    message: str,
) -> None:
    google = GoogleAds()
    with pytest.raises(ValueError, match=rf"google_ads\.json.*{message}") as error:
        _ = load_google_ads(
            environment(monkeypatch, tmp_path, settings=settings),
            session=google,
            now=NOW,
        )
    assert "not a key" not in str(error.value)
    assert not google.requests


def test_an_unlisted_source_reads_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path, "sources:\n  impact_radius:\n")
    google = GoogleAds()
    with pytest.raises(ValueError, match="sources.google_ads"):
        _ = load_google_ads(env, session=google, credentials=token(), now=NOW)
    assert not google.requests


def test_job_is_scheduled_only_with_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    manual = build_definitions(listing(monkeypatch, tmp_path, "google_ads"), env)
    job = manual.resolve_job_def("google_ads_load")
    assert job.tags["analytics/exclusive-resource"] == "google-ads"
    assert manual.schedules is None

    scheduled = build_definitions(client(monkeypatch, tmp_path, SCHEDULED), env)
    (timer,) = scheduled.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.job_name == "google_ads_load"
    assert timer.cron_schedule == "0 6 * * *"
    assert timer.default_status == dg.DefaultScheduleStatus.STOPPED

    unlisted = listing(monkeypatch, tmp_path, "impact_radius")
    assert not build_definitions(unlisted, env).jobs


def test_every_raw_table_and_column_is_described(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    google = GoogleAds(
        entities={
            "customer": [{"customer": {"id": CUSTOMER}}],
            "campaign": [campaign("1")],
            "ad_group": [{"adGroup": {"id": "11"}}],
            "ad_group_ad": [ad("11", "111")],
        },
        report=daily("1"),
    )
    _ = load_google_ads(
        environment(monkeypatch, tmp_path), session=google, credentials=token(), now=NOW
    )
    pipeline = dlt.attach(
        "google_ads", pipelines_dir=str(tmp_path / "state/google_ads/local")
    )
    tables = pipeline.default_schema.data_tables()
    # Reports without rows still have their described table.
    assert {t.get("name") for t in tables} == {*ENTITIES, *REPORTS}
    for table in tables:
        assert str(table.get("description", "")).strip(), table.get("name")
        for name, column in table.get("columns", {}).items():
            if not name.startswith("_dlt_"):
                assert str(column.get("description", "")).strip(), name


def test_today_is_the_reporting_time_zone_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = write_client(
        monkeypatch, tmp_path, "sources:\n  google_ads:\n", zone="America/Los_Angeles"
    )
    # 03:00 UTC on 21 November is still 20 November in Los Angeles.
    late = datetime(2026, 11, 21, 3, 0, tzinfo=UTC)
    report = load_google_ads(env, session=GoogleAds(), credentials=token(), now=late)
    assert (report["campaign_daily_from"], report["campaign_daily_through"]) == (
        "2026-10-21",
        "2026-11-20",
    )
