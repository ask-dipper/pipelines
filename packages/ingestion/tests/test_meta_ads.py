"""Meta Ads reads one window through dlt's REST client, against an offline
fake of the Graph API."""

import json
from collections.abc import Collection
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit import windowed
from analytics_ingestion.meta_ads.source import (
    AD_STATUSES,
    META_ADS,
    MetaApiError,
    windowed_source,
)
from tests.client_files import attach_only
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.meta_fakes import Meta, Row, decoded
from tests.source_environment import ACCOUNT, write_settings

# The account's Los Angeles days 29 to 31 October.
START = datetime(2026, 10, 30, tzinfo=UTC)
END = datetime(2026, 11, 1, tzinfo=UTC)
IN_WINDOW = "2026-10-30T10:00:00-0700"


def meta_error(raised: BaseException) -> MetaApiError:
    """dlt wraps a resource's error; Dagster shows the whole chain."""
    error: BaseException | None = raised
    while error is not None and not isinstance(error, MetaApiError):
        error = error.__cause__
    assert error is not None, f"no Meta error in {raised!r}"
    return error


def campaign(campaign_id: str, status: str = "ACTIVE", at: str = IN_WINDOW) -> Row:
    return {
        "id": campaign_id,
        "account_id": "1234",
        "name": f"Campaign {campaign_id}",
        "status": status,
        "effective_status": status,
        "daily_budget": "5000",
        "special_ad_categories": [],
        "updated_time": at,
    }


def ad(ad_id: str, status: str = "ACTIVE", creative: str = "c1") -> Row:
    return {
        "id": ad_id,
        "campaign_id": "1",
        "adset_id": "11",
        "name": f"Ad {ad_id}",
        "status": status,
        "effective_status": status,
        "creative": {"id": creative},
        "updated_time": IN_WINDOW,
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
        "video_p25_watched_actions": [{"action_type": "video_view", "value": "40"}],
        "video_thruplay_watched_actions": [
            {"action_type": "video_view", "value": "12"}
        ],
        "video_avg_time_watched_actions": [
            {"action_type": "video_view", "value": "4.5"}
        ],
    }


def fixture() -> Meta:
    return Meta(
        {
            "campaigns": [
                campaign("1"),
                campaign("2", "ARCHIVED"),
                campaign("3", "PAUSED"),
                campaign("4", at="2026-10-29T16:59:59-0700"),
            ],
            "adsets": [
                {
                    "id": "11",
                    "campaign_id": "1",
                    "targeting": {"geo_locations": {"countries": ["US"]}},
                    "updated_time": IN_WINDOW,
                }
            ],
            "ads": [ad("101"), ad("102", "ARCHIVED")],
            "adimages": [
                {"id": "1234:abc", "hash": "abc", "name": "blanket.jpg", "width": 1080},
                {"id": "1234:old", "hash": "old", "name": "unused.jpg"},
            ],
            "insights": [
                insight("101", "2026-10-30"),
                insight("102", "2026-10-30", "0.50"),
                insight("101", "2026-10-31"),
                insight("101", "2026-11-01"),
            ],
        },
        objects={
            "c1": {
                "id": "c1",
                "object_story_spec": {"page_id": "9"},
                "image_hash": "abc",
                "video_id": "v1",
            },
            "v1": {"id": "v1", "title": "Blanket reel", "length": 15.2},
        },
    )


def environment(root: Path, settings: Row | None = None) -> dict[str, str]:
    return write_settings(root, {"meta_ads": settings} if settings else None)


def load(
    root: Path,
    meta: Meta,
    window: tuple[datetime, datetime] = (START, END),
    tables: Collection[str] | None = None,
) -> windowed.Metadata:
    return windowed.load(
        windowed_source(lambda: meta), environment(root), window, tables
    )


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / "state/meta_ads/local/meta_ads.duckdb", sql)


def test_reads_every_page_of_the_objects_changed_in_the_window(
    tmp_path: Path,
) -> None:
    meta = fixture()

    report = load(tmp_path, meta)

    assert report["ad_accounts_rows"] == 1
    assert report["campaigns_rows"] == 3
    changed = [q for q in meta.query("campaigns") if "filtering" in q]
    assert [q.get("after") for q in changed] == [None, ["2"]]
    # Campaign 4 changed a second before the window.
    assert rows(
        tmp_path, "select id, status from raw_meta_ads.campaigns order by id"
    ) == [("1", "ACTIVE"), ("2", "ARCHIVED"), ("3", "PAUSED")]
    assert rows(
        tmp_path, "select id, creative_id from raw_meta_ads.ads order by id"
    ) == [("101", "c1"), ("102", "c1")]
    assert rows(
        tmp_path, "select currency, timezone_name from raw_meta_ads.ad_accounts"
    ) == [("USD", "America/Los_Angeles")]
    first = meta.requests[0]
    assert first.headers["Authorization"] == "Bearer secret-token"
    assert "secret-token" not in (first.url or "")


def test_objects_are_filtered_on_updated_time_and_archived_ones_kept(
    tmp_path: Path,
) -> None:
    meta = fixture()
    _ = load(tmp_path, meta)
    for edge in ("campaigns", "adsets", "ads"):
        query = next(q for q in meta.query(edge) if "filtering" in q)
        assert decoded(query["filtering"][0]) == [
            {"field": "updated_time", "operator": "GREATER_THAN", "value": 1793318399},
            {"field": "updated_time", "operator": "LESS_THAN", "value": 1793491200},
        ]
        statuses = cast(list[str], decoded(query["effective_status"][0]))
        # Meta rejects DELETED as a status filter.
        assert "ARCHIVED" in statuses
        assert "DELETED" not in statuses
    [ads] = [q for q in meta.query("ads") if "filtering" in q][:1]
    assert "creative{id}" in ads["fields"][0].split(",")
    # Meta answers a 500-row page of ads with HTTP 500.
    assert ads["limit"] == ["50"]
    assert START.timestamp() - 1 == 1793318399
    assert END.timestamp() == 1793491200


def test_every_listed_id_is_read_in_full_to_find_deleted_objects(
    tmp_path: Path,
) -> None:
    meta = fixture()
    before = datetime.now(UTC)

    report = load(tmp_path, meta, tables=["campaign_ids", "ad_set_ids", "ad_ids"])

    # Every campaign, the one changed before the window too.
    assert report["campaign_ids_rows"] == 4
    assert rows(tmp_path, "select id from raw_meta_ads.campaign_ids order by id") == [
        ("1",),
        ("2",),
        ("3",),
        ("4",),
    ]
    [(listed_at,)] = rows(
        tmp_path, "select distinct listed_at from raw_meta_ads.ad_ids"
    )
    assert isinstance(listed_at, datetime) and listed_at >= before
    for edge in ("campaigns", "adsets", "ads"):
        [query, *_] = meta.query(edge)
        assert "filtering" not in query
        assert query["fields"] == ["id"]
        # Meta rejects DELETED as a status filter; a deleted object is unlisted.
        assert "DELETED" not in cast(list[str], decoded(query["effective_status"][0]))


def test_insights_read_the_account_days_the_window_touches(tmp_path: Path) -> None:
    meta = fixture()
    report = load(tmp_path, meta)
    assert report["ad_insights_rows"] == 3
    # Meta answers big insights requests with HTTP 500, so every insights
    # request, each breakdown included, reads one day in small pages.
    days = ["2026-10-29", "2026-10-30", "2026-10-31"]
    for split in (None, *BREAKDOWN_NAMES):
        asked = [q for q in meta.query("insights") if q.get("breakdowns") == split]
        assert [q["time_range"][0] for q in asked if "after" not in q] == [
            json.dumps({"since": day, "until": day}) for day in days
        ]
        assert {q["limit"][0] for q in asked} == {"100"}
    [insights] = meta.query("insights")[:1]
    assert decoded(insights["filtering"][0]) == [
        {"field": "ad.effective_status", "operator": "IN", "value": AD_STATUSES}
    ]
    assert insights["level"] == ["ad"]
    assert insights["time_increment"] == ["1"]
    assert json.loads(insights["action_attribution_windows"][0]) == [
        "1d_click",
        "7d_click",
        "1d_view",
    ]


BREAKDOWN_NAMES = (
    ["age,gender"],
    ["publisher_platform,platform_position"],
    ["device_platform"],
    ["hourly_stats_aggregated_by_advertiser_time_zone"],
)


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


def test_reading_a_window_again_updates_rows_in_place(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    meta = fixture()
    meta.edges["campaigns"] = [campaign("1", "PAUSED")]
    meta.edges["insights"] = [insight("101", "2026-10-30", "20.00", purchases="5")]

    _ = load(tmp_path, meta)

    assert rows(
        tmp_path, "select id, status from raw_meta_ads.campaigns order by id"
    ) == [("1", "PAUSED"), ("2", "ARCHIVED"), ("3", "PAUSED")]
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


def test_one_table_reads_its_parents_without_storing_them(tmp_path: Path) -> None:
    meta = fixture()

    report = load(tmp_path, meta, tables=["ad_images"])

    assert report["ad_images_rows"] == 1
    assert meta.query("ads")
    assert not meta.query("campaigns")
    assert not meta.query("insights")
    assert (
        rows(
            tmp_path,
            "select table_name from information_schema.tables where table_schema = "
            "'raw_meta_ads' and table_name in ('ads', 'ad_creatives')",
        )
        == []
    )


def test_throttled_window_fails_with_meta_message(tmp_path: Path) -> None:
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
        _ = load(tmp_path, throttled)
    message = str(meta_error(raised.value))
    assert "User request limit reached" in message
    assert "throttling" in message
    assert "secret-token" not in message


def test_live_requests_retry_server_errors_with_a_timeout(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """Without an injected session, dlt's own session retries and times out."""
    statuses = {"campaigns": [503, 429, 200]}

    def edge(request: requests.PreparedRequest) -> str:
        path = urlsplit(request.url or "").path
        return path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")

    def status(request: requests.PreparedRequest) -> int:
        pending = statuses.get(edge(request), [])
        return pending.pop(0) if pending else 200

    def body(request: requests.PreparedRequest) -> str:
        payload: Row = (
            {"data": []} if edge(request) else {"id": ACCOUNT, "timezone_name": "UTC"}
        )
        return json.dumps(payload)

    timeouts = throttled_adapter("graph.facebook.com", body, status)

    report = windowed.load(META_ADS, environment(tmp_path), (START, END))

    assert report["campaigns_rows"] == 0
    assert not statuses["campaigns"]
    assert all(timeout is not None for timeout in timeouts)


@pytest.mark.parametrize(
    ("status", "code", "message"),
    [
        (400, 2, "Service temporarily unavailable"),
        (500, 1, "An unknown error occurred"),
    ],
)
def test_live_requests_retry_meta_transient_errors(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    status: int,
    code: int,
    message: str,
) -> None:
    """Meta reports a passing outage as code 1 or 2, even with HTTP 400."""
    failures = [status, status]

    def edge(request: requests.PreparedRequest) -> str:
        path = urlsplit(request.url or "").path
        return path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")

    answered: list[int] = []

    def answer(request: requests.PreparedRequest) -> int:
        failing = edge(request) == "insights" and failures
        answered.append(failures.pop(0) if failing else 200)
        return answered[-1]

    def body(request: requests.PreparedRequest) -> str:
        # The adapter asks for the status first, then the body.
        if answered[-1] != 200:
            return json.dumps({"error": {"message": message, "code": code}})
        payload: Row = (
            {"data": []} if edge(request) else {"id": ACCOUNT, "timezone_name": "UTC"}
        )
        return json.dumps(payload)

    _ = throttled_adapter("graph.facebook.com", body, answer)

    report = windowed.load(
        META_ADS, environment(tmp_path), (START, END), ["ad_insights"]
    )

    assert report["ad_insights_rows"] == 0
    assert not failures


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


def action_lists(table: str) -> tuple[str, ...]:
    """The action tables nested under ``table``."""
    if table == "ad_insights":
        return ("actions", "action_values", "cost_per_action_type")
    if table in {f"ad_insights_{n}" for n in ("age_gender", "placement", "device")}:
        return ("actions", "action_values")
    return ()


def test_every_raw_table_and_column_is_described(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    state = tmp_path / "state/meta_ads/local"
    schema = attach_only(state).default_schema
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
    nested = {f"{t.name}__{n}" for t in META_ADS.tables for n in action_lists(t.name)}
    assert set(tables) == {table.name for table in META_ADS.tables} | nested


def test_the_manifest_windows_objects_on_updated_time_and_insights_on_days() -> None:
    fields = {table.name: table.window_field for table in META_ADS.tables}
    assert fields["ad_accounts"] is None
    assert {fields[n] for n in ("campaigns", "ad_sets", "ads")} == {"updated_time"}
    assert META_ADS.table("ad_videos").parent == "ad_creatives"
    assert META_ADS.table("ad_creatives").parent == "ads"
    assert fields["ad_insights_hourly"] == "date_start"
    assert META_ADS.table("ad_insights_device").primary_key == (
        "ad_id",
        "date_start",
        "device_platform",
    )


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
        _ = windowed.load(
            windowed_source(lambda: meta), environment(tmp_path, settings), (START, END)
        )
    assert not meta.requests
