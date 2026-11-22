"""The shared Shopify load cycle, driven by an in-memory reader."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dlt
import pytest
from dlt.extract.resource import DltResource

from analytics_ingestion.shopify.errors import ConfigurationError, SourceError
from analytics_ingestion.shopify.load_cycle import (
    EPOCH,
    Connection,
    CycleReport,
    Page,
    RawTables,
    ReadMode,
    Run,
    Select,
    Tally,
    Window,
    run_load_cycle,
)
from analytics_ingestion.shopify.pipeline import LAG_SECONDS, Column, Row, pipeline
from analytics_ingestion.shopify.rejects import Reject, RejectLedger
from tests.shopify_fakes import SHOP, at, settings

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")


def _column(name: str, kind: str = "text") -> Column:
    return Column(name, kind, description=name)  # pyright: ignore[reportArgumentType]  # The test passes a plain str where a Literal column type is expected.


TABLES = RawTables(
    RejectLedger(
        "item_rejects", "items", "item_id", "item_status", "deleted", "checked_at"
    ),
    [
        _column("shop_id"),
        _column("item_id"),
        _column("updated_at", "timestamp"),
        _column("title"),
    ],
    {("parts",): [_column("part_id"), _column("item_updated_at", "timestamp")]},
    [
        _column("shop_id"),
        _column("item_id"),
        _column("updated_at", "timestamp"),
        _column("run_id"),
        _column("error"),
        _column("rejected_at", "timestamp"),
    ],
    query_version="q1",
    extraction_revision=3,
)


VERSIONED_TABLES = replace(
    TABLES,
    rejects=replace(TABLES.rejects, seen="item_observations"),
    seen_columns=[
        _column("shop_id"),
        _column("item_id"),
        _column("updated_at", "timestamp"),
        _column("content_hash"),
        _column("_batch_id"),
        _column("_observed_at", "timestamp"),
        _column("_extraction_kind"),
    ],
)


class Shop:
    """Items by ID: (updated_at, whether parsing fails, title)."""

    def __init__(self) -> None:
        self.items: dict[str, tuple[datetime, bool, str]] = {}
        self.windows: list[Window] = []
        self.id_reads: list[list[str]] = []

    def add(
        self, number: int, updated: datetime, bad: bool = False, title: str = "A"
    ) -> None:
        self.items[f"item/{number}"] = (updated, bad, title)


class FakeReader:
    def __init__(self, shop: Shop) -> None:
        self.shop = shop
        self.kept = 0
        self.pages = 0
        self.rejects: list[Reject] = []

    def read(self, window: Window) -> Iterator[Page]:
        self.shop.windows.append(window)
        yield self._page(
            item_id
            for item_id, (updated, _, _) in self.shop.items.items()
            if (window.start is None or window.start <= updated)
            and updated < window.end
        )

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        self.shop.id_reads.append(list(ids))
        yield self._page(item_id for item_id in ids if item_id in self.shop.items)

    def tally(self) -> Tally:
        return Tally(self.kept, self.pages, 0, 0, self.rejects)

    def _page(self, ids: Iterator[str]) -> Page:
        self.pages += 1
        page: list[tuple[Row, datetime]] = []
        for item_id in sorted(ids):
            updated, bad, title = self.shop.items[item_id]
            if bad:
                self.rejects.append(Reject(item_id, updated, "contract: broken"))
                continue
            self.kept += 1
            row: Row = {
                "shop_id": SHOP,
                "item_id": item_id,
                "updated_at": updated,
                "title": title,
                "parts": [{"part_id": f"{item_id}/p", "item_updated_at": updated}],
            }
            page.append((row, updated))
        return page


def cycle(
    root: Path,
    shop: Shop,
    mode: ReadMode = "bounded",
    start: datetime = START,
    end: datetime = END,
    run_id: str = "run",
    tables: RawTables = TABLES,
    select: Select | None = None,
) -> CycleReport:
    report = CycleReport(run_id, f"kind-{mode}")
    connection = Connection(SHOP, [], lambda: pytest.fail("no client is needed"))

    def evidence() -> Sequence[DltResource]:
        return [
            dlt.resource(
                [{"run_id": run_id, "records": report.records}],
                name="evidence",
                write_disposition="append",
            )
        ]

    run_load_cycle(
        pipeline(settings(root), "cycle"),
        connection,
        Run(run_id, f"kind-{mode}", mode, "updated_at", start, end),
        tables,
        report,
        reader=lambda: FakeReader(shop),
        evidence=evidence,
        select=select,
    )
    return report


def query(root: Path, sql: str) -> list[tuple[object, ...]]:
    with pipeline(settings(root), "cycle").sql_client() as client:
        rows = client.execute_sql(sql.replace("{s}", client.dataset_name)) or []
    return [tuple(row) for row in rows]


def test_bounded_run_loads_its_window_with_metadata_and_evidence(
    tmp_path: Path,
) -> None:
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5))
    shop.add(2, END)

    report = cycle(tmp_path, shop)

    assert shop.windows == [Window("updated_at", START, END)]
    assert (report.window_start, report.window_end) == (START, END)
    assert (report.records, report.pages, report.rejects) == (1, 1, 0)
    assert report.observed_started_at is not None
    assert query(
        tmp_path,
        "select item_id, _batch_id, _extraction_kind, _query_version,"
        " _extraction_revision, _api_version from {s}.items",
    ) == [("item/1", "run", "kind-bounded", "q1", 3, "2026-10")]
    assert query(tmp_path, "select part_id from {s}.items__parts") == [("item/1/p",)]
    assert query(tmp_path, "select run_id, records from {s}.evidence") == [("run", 1)]


def test_refresh_resumes_from_the_cursor_less_the_lag(tmp_path: Path) -> None:
    shop = Shop()
    shop.add(1, START + timedelta(minutes=30))
    _ = cycle(tmp_path, shop, "refresh", run_id="first")

    later = END + timedelta(hours=1)
    report = cycle(tmp_path, shop, "refresh", end=later, run_id="second")

    resumed = START + timedelta(minutes=28)
    assert shop.windows[-1] == Window("updated_at", resumed, later)
    assert report.window_start == resumed


def test_a_change_of_time_alone_adds_no_version(tmp_path: Path) -> None:
    shop = Shop()
    shop.add(1, at("2026-10-01T00:30:00Z"))
    _ = cycle(tmp_path, shop, "refresh", run_id="run-1", tables=VERSIONED_TABLES)

    # Parent and nested parent-version times change without a content change.
    shop.add(1, at("2026-10-01T00:40:00Z"))
    same = cycle(tmp_path, shop, "refresh", run_id="run-2", tables=VERSIONED_TABLES)

    assert (same.records, same.versions) == (1, 0)
    assert query(tmp_path, "select updated_at, _batch_id from {s}.items") == [
        (at("2026-10-01T00:30:00Z"), "run-1")
    ]
    assert query(
        tmp_path, "select updated_at, _batch_id from {s}.item_observations"
    ) == [(at("2026-10-01T00:40:00Z"), "run-2")]

    # The next refresh resumes from the observation, not the last new version.
    shop.add(1, at("2026-10-01T00:45:00Z"), title="B")
    changed = cycle(tmp_path, shop, "refresh", run_id="run-3", tables=VERSIONED_TABLES)
    assert changed.window_start == at("2026-10-01T00:38:00Z")
    assert changed.versions == 1

    # Content that returns to an earlier state is a new version.
    shop.add(1, at("2026-10-01T00:50:00Z"))
    back = cycle(tmp_path, shop, "refresh", run_id="run-4", tables=VERSIONED_TABLES)

    assert back.versions == 1
    assert query(tmp_path, "select title, updated_at from {s}.items order by 2") == [
        ("A", at("2026-10-01T00:30:00Z")),
        ("B", at("2026-10-01T00:45:00Z")),
        ("A", at("2026-10-01T00:50:00Z")),
    ]


def test_a_reject_closes_when_the_record_is_read_whole_without_a_new_version(
    tmp_path: Path,
) -> None:
    shop = Shop()
    shop.add(1, at("2026-10-01T00:30:00Z"))
    _ = cycle(tmp_path, shop, "refresh", run_id="run-1", tables=VERSIONED_TABLES)

    shop.add(1, at("2026-10-01T01:10:00Z"), bad=True)
    rejected = cycle(
        tmp_path,
        shop,
        "refresh",
        run_id="run-2",
        end=at("2026-10-01T02:00:00Z"),
        tables=VERSIONED_TABLES,
    )
    assert rejected.open_rejects == 1

    shop.add(1, at("2026-10-01T01:10:00Z"))
    fixed = cycle(
        tmp_path,
        shop,
        "refresh",
        run_id="run-3",
        end=at("2026-10-01T03:00:00Z"),
        tables=VERSIONED_TABLES,
    )

    assert (fixed.rereads, fixed.open_rejects, fixed.versions) == (1, 0, 0)
    assert shop.id_reads == [["item/1"]]
    assert query(tmp_path, "select updated_at, _batch_id from {s}.items") == [
        (at("2026-10-01T00:30:00Z"), "run-1")
    ]
    assert query(
        tmp_path, "select updated_at, _batch_id from {s}.item_observations"
    ) == [(at("2026-10-01T01:10:00Z"), "run-3")]
    assert query(tmp_path, "select count(*) from {s}.item_rejects") == [(1,)]


def test_sweep_reads_all_time_without_a_cursor(tmp_path: Path) -> None:
    shop = Shop()
    shop.add(1, EPOCH + timedelta(days=1))

    report = cycle(tmp_path, shop, "sweep")
    again = cycle(tmp_path, shop, "sweep", run_id="again")

    assert shop.windows == [Window("updated_at", None, END)] * 2
    assert (report.window_start, again.records) == (EPOCH, 1)


def test_refresh_rereads_open_rejects_and_records_each_version_once(
    tmp_path: Path,
) -> None:
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5), bad=True)
    first = cycle(tmp_path, shop, "refresh", run_id="first")
    assert (first.rejects, first.open_rejects) == (1, 1)
    assert first.oldest_open_reject is not None

    # The same bad version is read again but not recorded twice.
    again = cycle(tmp_path, shop, "refresh", run_id="again")
    assert (again.rereads, again.rejects, again.open_rejects) == (1, 0, 1)
    assert shop.id_reads == [["item/1"]]

    shop.add(1, START + timedelta(minutes=5))
    fixed = cycle(tmp_path, shop, "refresh", run_id="fixed")

    assert (fixed.rereads, fixed.open_rejects, fixed.oldest_open_reject) == (1, 0, None)
    assert query(tmp_path, "select item_id from {s}.items") == [("item/1",)]
    assert query(tmp_path, "select count(*) from {s}.item_rejects") == [(1,)]


def test_bounded_run_does_not_reread_rejects(tmp_path: Path) -> None:
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5), bad=True)
    _ = cycle(tmp_path, shop)

    report = cycle(tmp_path, shop, run_id="again")

    assert (shop.id_reads, report.rereads, report.open_rejects) == ([], 0, 1)


def test_nothing_left_to_read_writes_no_evidence(tmp_path: Path) -> None:
    shop = Shop()
    _ = cycle(tmp_path, shop, "refresh", end=END, run_id="first")

    report = cycle(tmp_path, shop, "refresh", end=START, run_id="empty")

    assert len(shop.windows) == 1
    assert report.observed_started_at is None
    assert query(tmp_path, "select run_id from {s}.evidence") == [("first",)]


def test_reader_failure_loads_nothing(tmp_path: Path) -> None:
    class Failing(FakeReader):
        def read(self, window: Window) -> Iterator[Page]:
            yield from super().read(window)
            raise SourceError("source broke")

    shop = Shop()
    shop.add(1, START + timedelta(minutes=5))
    with pytest.raises(SourceError, match="source broke"):
        run_load_cycle(
            pipeline(settings(tmp_path), "cycle"),
            Connection(SHOP, [], lambda: pytest.fail("no client is needed")),
            Run("run", "kind", "bounded", "updated_at", START, END),
            TABLES,
            CycleReport("run", "kind"),
            reader=lambda: Failing(shop),
            evidence=lambda: pytest.fail("evidence must not load"),
        )

    with pipeline(settings(tmp_path), "cycle").sql_client() as client:
        assert not client.has_dataset()


def test_metadata_places_source_keys_before_load_ids() -> None:
    class Report(CycleReport):
        RECORDS_KEY = "items"

        def extra_metadata(self) -> dict[str, str | int | float | None]:
            return {"extra": 1}

    report = Report("run", "kind")
    report.records, report.load_ids = 4, ["a", "b"]

    keys = list(report.metadata())

    assert report.metadata()["items"] == 4
    assert keys[-2:] == ["extra", "load_ids"]
    assert report.metadata()["load_ids"] == "a,b"


def test_a_refresh_is_complete_until_its_end_less_the_lag(tmp_path: Path) -> None:
    """Shopify may show a change up to the lag late, so the tail is not final."""
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5))

    report = cycle(tmp_path, shop, "refresh")

    assert report.complete_until == END - timedelta(seconds=LAG_SECONDS)


def test_a_sweep_is_complete_until_its_end_less_the_lag(tmp_path: Path) -> None:
    shop = Shop()
    shop.add(1, EPOCH + timedelta(days=1))

    report = cycle(tmp_path, shop, "sweep")

    assert report.complete_until == END - timedelta(seconds=LAG_SECONDS)


def test_a_bounded_window_claims_nothing(tmp_path: Path) -> None:
    """A reread of one window says nothing about changes outside it."""
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5))

    report = cycle(tmp_path, shop)

    assert report.complete_until is None


def test_an_open_reject_does_not_hold_completeness_back(tmp_path: Path) -> None:
    """The window was read whole; the open-rejects check reports the reject."""
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5), bad=True)
    shop.add(2, START + timedelta(minutes=30))

    report = cycle(tmp_path, shop, "refresh")

    assert report.open_rejects == 1
    assert report.complete_until == END - timedelta(seconds=LAG_SECONDS)


def test_a_refresh_with_nothing_left_to_read_claims_nothing(tmp_path: Path) -> None:
    shop = Shop()
    _ = cycle(tmp_path, shop, "refresh", end=END, run_id="first")

    report = cycle(tmp_path, shop, "refresh", end=START, run_id="empty")

    assert report.complete_until is None


def test_a_bounded_run_can_read_only_chosen_records_of_its_window(
    tmp_path: Path,
) -> None:
    """The run is still a read of the window: it records it and its evidence,
    takes no cursor, and loads only what was chosen, by ID."""
    shop = Shop()
    shop.add(1, START + timedelta(minutes=5))
    shop.add(2, START + timedelta(minutes=30))
    _ = cycle(tmp_path, shop, "refresh", run_id="first")
    shop.add(1, START + timedelta(minutes=40), title="B")
    asked: list[Window] = []

    def select(window: Window) -> list[str]:
        asked.append(window)
        return ["item/1"]

    report = cycle(tmp_path, shop, run_id="chosen", select=select)
    again = cycle(tmp_path, shop, "refresh", end=END + timedelta(hours=1))

    assert asked == [Window("updated_at", START, END)]
    assert shop.id_reads == [["item/1"]]
    assert (report.window_start, report.window_end) == (START, END)
    assert (report.records, report.complete_until) == (1, None)
    assert report.observed_started_at is not None
    assert query(tmp_path, "select item_id, title from {s}.items order by 1") == [
        ("item/1", "B"),
        ("item/2", "A"),
    ]
    assert query(tmp_path, "select run_id from {s}.evidence order by 1") == [
        ("chosen",),
        ("first",),
        ("run",),
    ]
    # The refresh cursor is where the first refresh left it, less the lag.
    assert again.window_start == START + timedelta(minutes=28)


def test_only_a_bounded_run_may_choose_its_records(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="bounded"):
        _ = cycle(tmp_path, Shop(), "refresh", select=lambda _: [])


def test_a_refresh_whose_cursor_is_ahead_of_the_clock_fails(tmp_path: Path) -> None:
    shop = Shop()
    ahead = datetime.now(UTC) + timedelta(hours=5)

    with pytest.raises(ConfigurationError, match="can read nothing"):
        _ = cycle(tmp_path, shop, "refresh", start=ahead, end=datetime.now(UTC))

    assert shop.windows == []
