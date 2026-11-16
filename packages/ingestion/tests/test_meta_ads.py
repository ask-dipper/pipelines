"""Meta Ads through dlt's REST client, against an offline fake of the Graph API."""

import json
import shutil
from collections.abc import Mapping
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlencode, urlsplit

import dagster as dg
import dlt
import duckdb
import pytest
import requests
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.destinations.insert_job_client import InsertValuesLoadJob
from dlt.pipeline.exceptions import PipelineStepFailed
from requests.adapters import HTTPAdapter
from requests.hooks import dispatch_hook

from analytics_ingestion.defs import meta_ads as meta_ads_defs
from analytics_ingestion.defs.meta_ads import build_definitions
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.meta_ads.source import (
    AD_STATUSES,
    MetaApiError,
    load_meta_ads,
    pipeline_name,
)
from tests.client_files import client

ACCOUNT = "act_1234"
# 05:00 UTC is still 1 November in the account's Los Angeles time zone.
NOW = datetime(2026, 11, 2, 5, 0, tzinfo=UTC)
TODAY = date(2026, 11, 1)
HISTORY = date(2026, 10, 1)
Row = dict[str, object]


def decoded(text: str) -> object:
    value: object = json.loads(text)  # pyright: ignore[reportAny] Test JSON; asserts check its shape.
    return value


class Meta(requests.Session):
    """Answers Graph API v27.0 reads for one ad account from memory.

    Each edge returns ``page_size`` rows per page and links the next page with
    an ``after`` cursor, as Meta does. Insights rows are filtered to the
    requested ``time_range``. ``errors`` maps an edge to a response that
    replaces it."""

    def __init__(
        self,
        edges: dict[str, list[Row]] | None = None,
        *,
        page_size: int = 2,
        errors: dict[str, tuple[int, str]] | None = None,
    ) -> None:
        super().__init__()
        self.edges = edges or {}
        self.page_size = page_size
        self.errors = errors or {}
        self.requests: list[requests.PreparedRequest] = []

    def query(self, edge: str) -> list[dict[str, list[str]]]:
        return [
            parse_qs(urlsplit(r.url or "").query)
            for r in self.requests
            if urlsplit(r.url or "").path == f"/v27.0/{ACCOUNT}/{edge}"
        ]

    def send(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, request: requests.PreparedRequest, **_: object
    ) -> requests.Response:
        self.requests.append(request)
        url = urlsplit(request.url or "")
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        edge = url.path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")
        if edge in self.errors:
            status, error = self.errors[edge]
            return reply(request, error, status)
        if not edge:
            return reply(
                request,
                json.dumps(
                    {
                        "id": ACCOUNT,
                        "account_id": "1234",
                        "name": "Fixture account",
                        "currency": "USD",
                        "timezone_name": "America/Los_Angeles",
                        "account_status": 1,
                        "owner": "not requested",
                    }
                ),
            )
        rows = self.edges.get(edge, [])
        if edge == "insights":
            window = cast(dict[str, str], decoded(query["time_range"]))
            rows = [
                r
                for r in rows
                if window["since"] <= str(r["date_start"]) <= window["until"]
            ]
        start = int(query.get("after", "0"))
        paging: dict[str, str] = {}
        if start + self.page_size < len(rows):
            following = {**query, "after": str(start + self.page_size)}
            paging["next"] = (
                f"https://graph.facebook.com{url.path}?{urlencode(following)}"
            )
        page = {"data": rows[start : start + self.page_size], "paging": paging}
        return reply(request, json.dumps(page))


def reply(
    request: requests.PreparedRequest, body: str, status: int = 200
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response.request = request
    response.url = request.url or ""
    response._content = body.encode()  # pyright: ignore[reportPrivateUsage]
    # A real session runs the request's response hooks inside send.
    return dispatch_hook("response", request.hooks, response)  # pyright: ignore[reportUnknownVariableType]


def meta_error(raised: BaseException) -> MetaApiError:
    """dlt wraps a resource's error; Dagster shows the whole chain."""
    error: BaseException | None = raised
    while error is not None and not isinstance(error, MetaApiError):
        error = error.__cause__
    assert error is not None, f"no Meta error in {raised!r}"
    return error


def campaign(campaign_id: str, status: str = "ACTIVE") -> Row:
    return {
        "id": campaign_id,
        "account_id": "1234",
        "name": f"Campaign {campaign_id}",
        "status": status,
        "effective_status": status,
        "daily_budget": "5000",
        "special_ad_categories": [],
        "updated_time": "2026-10-01T10:00:00-0700",
    }


def ad(ad_id: str, status: str = "ACTIVE") -> Row:
    return {
        "id": ad_id,
        "campaign_id": "1",
        "adset_id": "11",
        "name": f"Ad {ad_id}",
        "status": status,
        "effective_status": status,
        "creative": {"id": "c1"},
    }


def insight(ad_id: str, day: str, spend: str = "12.34", purchases: str = "2") -> Row:
    return {
        "ad_id": ad_id,
        "adset_id": "11",
        "campaign_id": "1",
        "account_id": "1234",
        "date_start": day,
        "date_stop": day,
        "account_currency": "USD",
        "spend": spend,
        "impressions": "1000",
        "clicks": "25",
        "ctr": "2.5",
        "actions": [
            {"action_type": "link_click", "value": "20", "1d_click": "20"},
            {
                "action_type": "purchase",
                "value": purchases,
                "1d_click": "1",
                "7d_click": purchases,
                "1d_view": "1",
            },
        ],
        "action_values": [
            {"action_type": "purchase", "value": "150.5", "7d_click": "150.5"}
        ],
    }


def fixture() -> Meta:
    return Meta(
        {
            "campaigns": [
                campaign("1"),
                campaign("2", "ARCHIVED"),
                campaign("3", "DELETED"),
            ],
            "adsets": [
                {
                    "id": "11",
                    "campaign_id": "1",
                    "targeting": {"geo_locations": {"countries": ["US"]}},
                }
            ],
            "ads": [ad("101"), ad("102", "DELETED")],
            "adcreatives": [{"id": "c1", "object_story_spec": {"page_id": "9"}}],
            "insights": [
                insight("101", "2026-10-30"),
                insight("102", "2026-10-30", "0.50"),
                insight("101", "2026-10-31"),
            ],
        }
    )


def environment(root: Path, settings: Row | None = None) -> dict[str, str]:
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / "meta_ads.json").write_text(
        json.dumps(
            settings or {"access_token": "secret-token", "ad_account_id": ACCOUNT}
        )
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def instant(day: date) -> datetime:
    """A schedule start whose day is ``day`` in the account's time zone."""
    return datetime.combine(day, time(12), UTC)


def load(
    root: Path, meta: Meta, now: datetime = NOW, history: date = HISTORY
) -> Metadata:
    return load_meta_ads(
        environment(root), schedule_start=instant(history), session=meta, now=now
    )


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    raw = root / "state/meta_ads/local/meta_ads.duckdb"
    with duckdb.connect(str(raw), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def test_reads_every_page_of_every_table(tmp_path: Path) -> None:
    meta = fixture()

    report = load(tmp_path, meta)

    assert report["ad_accounts_rows"] == 1
    assert report["campaigns_rows"] == 3
    assert report["ad_insights_rows"] == 3
    assert [q.get("after") for q in meta.query("campaigns")] == [None, ["2"]]
    assert rows(
        tmp_path, "select id, status from raw_meta_ads.campaigns order by id"
    ) == [
        ("1", "ACTIVE"),
        ("2", "ARCHIVED"),
        ("3", "DELETED"),
    ]
    assert rows(
        tmp_path, "select id, creative_id from raw_meta_ads.ads order by id"
    ) == [
        ("101", "c1"),
        ("102", "c1"),
    ]
    assert rows(
        tmp_path, "select currency, timezone_name from raw_meta_ads.ad_accounts"
    ) == [("USD", "America/Los_Angeles")]
    first = meta.requests[0]
    assert first.headers["Authorization"] == "Bearer secret-token"
    assert "secret-token" not in (first.url or "")


def test_requests_archived_and_deleted_objects(tmp_path: Path) -> None:
    meta = fixture()
    _ = load(tmp_path, meta)
    [ads] = meta.query("ads")[:1]
    assert "DELETED" in cast(list[str], decoded(ads["effective_status"][0]))
    assert "ARCHIVED" in cast(list[str], decoded(ads["effective_status"][0]))
    assert "creative{id}" in ads["fields"][0].split(",")
    assert ads["limit"] == ["500"]
    [insights] = meta.query("insights")[:1]
    assert decoded(insights["filtering"][0]) == [
        {"field": "ad.effective_status", "operator": "IN", "value": AD_STATUSES}
    ]
    assert "DELETED" in AD_STATUSES
    assert insights["level"] == ["ad"]
    assert insights["time_increment"] == ["1"]
    assert json.loads(insights["action_attribution_windows"][0]) == [
        "1d_click",
        "7d_click",
        "1d_view",
    ]
    assert "effective_status" not in meta.query("adcreatives")[0]


def test_insights_keep_exact_money_and_nest_actions_by_window(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    assert rows(
        tmp_path,
        "select ad_id, date_start, spend, impressions from raw_meta_ads.ad_insights "
        "order by ad_id, date_start",
    ) == [
        ("101", date(2026, 10, 30), Decimal("12.34"), 1000),
        ("101", date(2026, 10, 31), Decimal("12.34"), 1000),
        ("102", date(2026, 10, 30), Decimal("0.5"), 1000),
    ]
    assert rows(
        tmp_path,
        "select a.action_type, a.value, a.click_1d, a.click_7d, a.view_1d "
        "from raw_meta_ads.ad_insights__actions a join raw_meta_ads.ad_insights i "
        "on a._dlt_parent_id = i._dlt_id "
        "where i.ad_id = '101' and i.date_start = '2026-10-30' order by 1",
    ) == [("link_click", 20, 20, None, None), ("purchase", 2, 1, 2, 1)]
    assert rows(
        tmp_path, "select count(*) from raw_meta_ads.ad_insights__action_values"
    ) == [(3,)]


def test_rerun_updates_rows_in_place(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    meta = fixture()
    meta.edges["campaigns"] = [campaign("1", "PAUSED")]
    meta.edges["insights"] = [insight("101", "2026-10-30", "20.00", purchases="5")]

    _ = load(tmp_path, meta)

    assert rows(
        tmp_path, "select id, status from raw_meta_ads.campaigns order by id"
    ) == [
        ("1", "PAUSED"),
        ("2", "ARCHIVED"),
        ("3", "DELETED"),
    ]
    assert rows(
        tmp_path,
        "select ad_id, date_start, spend from raw_meta_ads.ad_insights order by 1, 2",
    ) == [
        ("101", date(2026, 10, 30), Decimal("20")),
        ("101", date(2026, 10, 31), Decimal("12.34")),
        ("102", date(2026, 10, 30), Decimal("0.5")),
    ]
    purchases = rows(
        tmp_path,
        "select a.click_7d from raw_meta_ads.ad_insights__actions a "
        "join raw_meta_ads.ad_insights i on a._dlt_root_id = i._dlt_id "
        "where i.ad_id = '101' and i.date_start = '2026-10-30' "
        "and a.action_type = 'purchase'",
    )
    assert purchases == [(5,)]


def test_window_starts_at_history_and_reads_at_most_90_days(tmp_path: Path) -> None:
    meta = fixture()
    report = load(tmp_path, meta, history=date(2026, 1, 1))
    assert (report["window_start"], report["window_end"]) == (
        "2026-01-01",
        "2026-03-31",
    )
    assert json.loads(meta.query("insights")[0]["time_range"][0]) == {
        "since": "2026-01-01",
        "until": "2026-03-31",
    }
    # The next run rereads the 28 days before the last covered day.
    report = load(tmp_path, fixture(), history=date(2026, 1, 1))
    assert (report["window_start"], report["window_end"]) == (
        "2026-03-03",
        "2026-05-31",
    )


def test_lost_local_state_resumes_from_the_warehouse(tmp_path: Path) -> None:
    history = date(2026, 1, 1)
    _ = load(tmp_path, fixture(), history=history)
    _ = load(tmp_path, fixture(), history=history)
    state = tmp_path / "state/meta_ads/local"
    [folder] = [path for path in state.iterdir() if path.is_dir()]
    shutil.rmtree(folder)

    report = load(tmp_path, fixture(), history=history)

    assert (report["window_start"], report["window_end"]) == (
        "2026-05-03",
        "2026-07-31",
    )


def test_failed_load_finishes_before_the_next_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = InsertValuesLoadJob.run

    def fail(job: InsertValuesLoadJob) -> None:
        if job.load_table_name == "ad_insights":
            raise DestinationTerminalException("fixture failed destination job")
        original(job)

    history = date(2026, 1, 1)
    first = fixture()
    first.edges["insights"] = [insight("101", "2026-01-05")]
    with monkeypatch.context() as patch:
        patch.setattr(InsertValuesLoadJob, "run", fail)
        with pytest.raises(
            Exception, match="fixture failed destination job|failed jobs"
        ):
            _ = load(tmp_path, first, history=history)

    report = load(tmp_path, fixture(), history=history)

    assert report["window_start"] == "2026-03-03"
    assert rows(tmp_path, "select ad_id, date_start from raw_meta_ads.ad_insights") == [
        ("101", date(2026, 1, 5))
    ]


def test_future_history_loads_objects_and_no_insights(tmp_path: Path) -> None:
    meta = fixture()
    report = load(tmp_path, meta, history=TODAY + timedelta(days=1))
    assert report["campaigns_rows"] == 3
    assert not meta.query("insights")
    assert "window_start" not in report
    assert load(tmp_path, fixture())["window_start"] == HISTORY.isoformat()


def test_caught_up_runs_reread_28_days(tmp_path: Path) -> None:
    first = load(tmp_path, fixture())
    assert (first["window_start"], first["window_end"]) == ("2026-10-01", "2026-11-01")
    again = load(tmp_path, fixture())
    assert (again["window_start"], again["window_end"]) == ("2026-10-04", "2026-11-01")


def test_a_history_older_than_meta_keeps_starts_inside_the_retention(
    tmp_path: Path,
) -> None:
    report = load(tmp_path, fixture(), history=date(2020, 1, 1))
    assert report["window_start"] == (TODAY - timedelta(days=1080)).isoformat()


def test_empty_account_loads_and_advances(tmp_path: Path) -> None:
    report = load(tmp_path, Meta())
    assert report["ad_insights_rows"] == 0
    assert report["campaigns_rows"] == 0
    assert report["window_end"] == TODAY.isoformat()


def test_throttled_run_fails_with_meta_message_and_skips_no_days(
    tmp_path: Path,
) -> None:
    throttled = fixture()
    throttled.errors["insights"] = (
        400,
        json.dumps(
            {
                "error": {
                    "message": "(#17) User request limit reached",
                    "type": "OAuthException",
                    "code": 17,
                    "error_subcode": 2446079,
                    "fbtrace_id": "trace1",
                }
            }
        ),
    )
    with pytest.raises(PipelineStepFailed) as raised:
        _ = load(tmp_path, throttled, history=date(2026, 1, 1))
    message = str(meta_error(raised.value))
    assert "User request limit reached" in message
    assert "throttling" in message
    assert "secret-token" not in message

    report = load(tmp_path, fixture(), history=date(2026, 1, 1))
    assert report["window_start"] == "2026-01-01"


def test_live_requests_retry_server_errors_with_a_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without an injected session, dlt's own session retries and times out."""
    statuses = {"campaigns": [503, 429, 200]}
    timeouts: list[object] = []

    def send(
        _: HTTPAdapter, request: requests.PreparedRequest, **kwargs: object
    ) -> requests.Response:
        url = urlsplit(request.url or "")
        if url.hostname != "graph.facebook.com":
            response = requests.Response()
            response.status_code = 204  # dlt telemetry, not the source.
            return response
        timeouts.append(kwargs.get("timeout"))
        edge = url.path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")
        pending = statuses.get(edge, [])
        status = pending.pop(0) if pending else 200
        payload: Row = {"data": []} if edge else {"id": ACCOUNT, "timezone_name": "UTC"}
        response = reply(request, json.dumps(payload), status)
        response.headers["Retry-After"] = "0"
        return response

    monkeypatch.setattr(HTTPAdapter, "send", send)

    report = load_meta_ads(
        environment(tmp_path), schedule_start=instant(HISTORY), now=NOW
    )

    assert report["campaigns_rows"] == 0
    assert not statuses["campaigns"]
    assert all(timeout is not None for timeout in timeouts)


def test_unreadable_error_reports_the_status(tmp_path: Path) -> None:
    with pytest.raises(PipelineStepFailed) as raised:
        _ = load(
            tmp_path, Meta(errors={"campaigns": (502, "<html>bad gateway</html>")})
        )
    assert str(meta_error(raised.value)) == "Meta API returned HTTP 502"


def test_rejected_account_read_fails_before_loading(tmp_path: Path) -> None:
    error = {"error": {"message": "Invalid OAuth access token.", "code": 190}}
    with pytest.raises(MetaApiError, match="Invalid OAuth access token"):
        _ = load(tmp_path, Meta(errors={"": (400, json.dumps(error))}))


def test_every_raw_table_and_column_is_described(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    state = tmp_path / "state/meta_ads/local"
    name = pipeline_name("local", ACCOUNT, ("duckdb", str(state / "meta_ads.duckdb")))
    schema = dlt.attach(name, pipelines_dir=str(state)).default_schema
    tables = {table.get("name", ""): table for table in schema.data_tables()}
    problems = [
        f"{name}: {problem}"
        for name, table in tables.items()
        for problem in ([] if table.get("description") else ["table description"])
        + [
            column
            for column, spec in table.get("columns", {}).items()
            if not column.startswith("_dlt") and not spec.get("description")
        ]
    ]
    assert problems == []
    assert set(tables) == {
        "ad_accounts",
        "campaigns",
        "ad_sets",
        "ads",
        "ad_creatives",
        "ad_insights",
        "ad_insights__actions",
        "ad_insights__action_values",
        "ad_insights__cost_per_action_type",
    }


@pytest.mark.parametrize(
    "settings",
    [
        {"ad_account_id": ACCOUNT},
        {"access_token": "token"},
        {"access_token": "token", "ad_account_id": "1234"},
    ],
)
def test_settings_are_checked_before_any_request(tmp_path: Path, settings: Row) -> None:
    meta = fixture()
    with pytest.raises(ValueError, match="meta_ads.json"):
        _ = load_meta_ads(
            environment(tmp_path, settings),
            schedule_start=instant(HISTORY),
            session=meta,
            now=NOW,
        )
    assert not meta.requests


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, options: str | None
) -> dg.Definitions:
    body = "sources:\n  impact_radius:\n"
    if options is not None:
        body += f"  meta_ads: {options}\n"
    return build_definitions(client(monkeypatch, tmp_path, body), environment(tmp_path))


def test_job_registers_only_when_listed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert not definitions(monkeypatch, tmp_path, None).jobs
    listed = definitions(monkeypatch, tmp_path, "{}")
    job = listed.resolve_job_def("meta_ads_load")
    assert job.tags["analytics/exclusive-resource"] == "meta-ads"
    assert listed.schedules is None


@pytest.mark.parametrize(
    ("refresh", "cron"),
    [("", "0 6 * * *"), (", refresh: '30 4 * * 1'", "30 4 * * 1")],
)
def test_schedule_comes_from_client_yaml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, refresh: str, cron: str
) -> None:
    listed = definitions(
        monkeypatch,
        tmp_path,
        f"{{schedule: {{start: '2024-01-01T00:00:00-05:00'{refresh}}}}}",
    )
    [timer] = list(listed.schedules or [])
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.name == "meta_ads_refresh_schedule"
    assert timer.job_name == "meta_ads_load"
    assert timer.cron_schedule == cron
    assert timer.default_status == dg.DefaultScheduleStatus.STOPPED


@pytest.mark.parametrize(
    ("options", "first"),
    [
        (
            "{schedule: {start: '2024-01-01T00:00:00-05:00'}}",
            datetime.fromisoformat("2024-01-01T00:00:00-05:00"),
        ),
        ("{}", None),
    ],
)
def test_job_starts_insights_at_the_schedule_start(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    options: str,
    first: datetime | None,
) -> None:
    starts: list[datetime | None] = []

    def fake(_env: Mapping[str, str], *, schedule_start: datetime | None) -> Metadata:
        starts.append(schedule_start)
        return {}

    monkeypatch.setattr(meta_ads_defs, "load_meta_ads", fake)
    job = definitions(monkeypatch, tmp_path, options).resolve_job_def("meta_ads_load")
    with dg.instance_for_test() as instance:
        assert job.execute_in_process(instance=instance).success
    assert starts == [first]


def test_without_a_schedule_the_first_run_reads_28_days(tmp_path: Path) -> None:
    meta = fixture()
    report = load_meta_ads(
        environment(tmp_path), schedule_start=None, session=meta, now=NOW
    )
    assert report["window_start"] == (TODAY - timedelta(days=28)).isoformat()
