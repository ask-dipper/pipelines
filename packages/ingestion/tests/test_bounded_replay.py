"""Offline experiment, not a new Klaviyo scheduler or a source cursor."""

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from urllib.parse import parse_qs, urlsplit

import dagster as dg
import pytest
from analytics_client_config.run_tags import READ_FROM
from dlt.common.storages.load_storage import LoadStorage
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit import incremental, partitioned
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.duckdb_reads import coverage, raw_file
from tests.klaviyo_fakes import FakeKlaviyo, Page, attribution, environment, event, rows

DAY = "2026-01-02"
START = datetime.fromisoformat(DAY).replace(tzinfo=UTC)
BLOCK = timedelta(hours=3)
TARGET = START + 4 * BLOCK
LATER = TARGET + BLOCK
ACTIVITY = ("events", "event_attributions", "profiles")
KEYS = [dg.AssetKey(["raw", "klaviyo", name]) for name in ACTIVITY]


def test_daily_progress_and_a_widening_retry() -> None:
    daily = dg.DailyPartitionsDefinition(start_date="2026-01-01", timezone="UTC")
    tags: dict[str, str] = {}
    context = SimpleNamespace(
        partition_time_window=daily.time_window_for_partition_key(DAY),
        run=SimpleNamespace(tags=tags),
    )
    with dg.instance_for_test() as instance:

        def since() -> datetime | None:
            return incremental.read_on_from(instance, KEYS, (DAY, START))

        # Smaller pages within a single run are not checkpoints.
        assert since() is None
        for attempted in (TARGET, LATER):
            assert partitioned.run_window(
                cast(dg.AssetExecutionContext, context), attempted
            ) == (START, attempted)

        for key, blocks in zip(KEYS, (3, 3, 2), strict=True):
            instance.report_runless_asset_event(
                dg.AssetMaterialization(
                    key,
                    partition=DAY,
                    metadata={"window_end": (START + blocks * BLOCK).isoformat()},
                )
            )
            assert not incremental.complete_days(instance, daily, key, [DAY])
        earliest = START + 2 * BLOCK
        assert since() == earliest - incremental.OVERLAP
        assert (
            incremental.held_back_windowed(instance, {KEYS[-1]: False}, DAY, LATER)
            == earliest
        )
        tags[READ_FROM] = (earliest - incremental.OVERLAP).isoformat()
        assert partitioned.run_window(
            cast(dg.AssetExecutionContext, context), LATER
        ) == (earliest - incremental.OVERLAP, LATER)
        # Even a complete read today cannot cover missing yesterday.
        assert not partitioned.gap_free(
            instance, daily, (DAY, DAY), dict.fromkeys(KEYS, True)
        )


def bounded(start: datetime, target: datetime) -> Iterator[tuple[datetime, datetime]]:
    """Test-only caller. Advance by committed instants, not wall-clock days."""
    while start < target:
        end = min(start + BLOCK, target)
        yield start, end
        start = end


def pages_for(
    window: tuple[datetime, datetime], *, late: bool, failed: bool = False
) -> list[Page]:
    first, end = window
    events: list[dict[str, object]] = []
    links: list[dict[str, object]] = []
    for minute in (0, 359, 360, 540, 720, 900):
        at = START + timedelta(minutes=minute)
        if not first <= at < end or (minute == 359 and not late):
            continue
        identity = f"E{minute}"
        link = f"A{minute}"
        row = event(identity, [link], profile=f"P{minute}")
        attrs = cast(dict[str, object], row["attributes"])
        attrs["datetime"] = at.isoformat()
        events.append(row)
        links.append(attribution(link, identity))
    pages: list[Page] = [{"data": events, "included": links}]
    if failed:
        pages.append({"data": "truncated"})
    return pages


def serve(
    root: Path,
    tables: tuple[str, ...],
    window: tuple[datetime, datetime],
    pages: list[Page],
) -> None:
    first, end = window
    root.mkdir(exist_ok=True)
    api = FakeKlaviyo({"events": pages})
    try:
        with pytest.MonkeyPatch.context() as patch:
            _ = api.install(patch)
            report = load(KLAVIYO, environment(root), window, tables)
        if first == START + BLOCK:
            assert report["events_rows"] == 0
    finally:
        bounds = parse_qs(urlsplit(api.requests[0].url or "").query)["filter"][0]
        assert f"greater-or-equal(datetime,{first.isoformat()})" in bounds
        assert f"less-than(datetime,{end.isoformat()})" in bounds
        assert api.paths().count("/api/events") == len(pages)
        assert set(api.paths()) <= (
            {"/api/events", "/api/profiles"} if tables == ACTIVITY else {"/api/events"}
        )


def result(root: Path, tables: tuple[str, ...]) -> list[list[tuple[object, ...]]]:
    queries = ["select id, datetime, profile_id from raw_klaviyo.events order by id"]
    if tables == ACTIVITY:
        queries.extend(
            [
                "select id,event_id from raw_klaviyo.event_attributions order by id",
                "select id from raw_klaviyo.profiles order by id",
            ]
        )
    return [rows(root, sql) for sql in queries]


@pytest.mark.parametrize(("day", "hours"), [("2026-03-08", 23), ("2026-11-01", 25)])
def test_subday_targets_respect_local_midnights(day: str, hours: int) -> None:
    daily = dg.DailyPartitionsDefinition(
        start_date="2026-01-01", timezone="America/New_York"
    )
    span = daily.time_window_for_partition_key(day)
    start, end = span.start.astimezone(UTC), span.end.astimezone(UTC)
    assert end - start == timedelta(hours=hours)
    slices = list(bounded(start, end))
    assert slices[0][0] == start and slices[-1][1] == end
    assert all(
        left[1] == right[0] for left, right in zip(slices, slices[1:], strict=False)
    )
    assert all(timedelta(0) < last - first <= BLOCK for first, last in slices)


@pytest.mark.parametrize("tables", [ACTIVITY, ("events",)])
def test_retry_the_same_unconfirmed_slice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tables: tuple[str, ...]
) -> None:
    root, control = tmp_path / "retry", tmp_path / "control"
    marker = tmp_path / "confirmed"
    scratch: list[int] = []
    commit = LoadStorage.commit_new_load_package

    def sampled(storage: LoadStorage, load_id: str) -> None:
        scratch.append(
            sum(f.stat().st_size for f in tmp_path.rglob("*_jobs/*") if f.is_file())
        )
        commit(storage, load_id)

    monkeypatch.setattr(LoadStorage, "commit_new_load_package", sampled)
    seen: list[tuple[datetime, datetime]] = []

    def read(
        first: datetime, end: datetime, *, failed: bool = False, ack: bool = True
    ) -> None:
        assert end - first <= BLOCK
        seen.append((first, end))
        window = (first, end)
        serve(
            root, tables, window, pages_for(window, late=len(seen) > 3, failed=failed)
        )
        # These are not reads of every required table of the source.
        assert coverage(raw_file(root, "klaviyo")) == {}
        if ack:
            _ = marker.write_text(end.isoformat())

    # The first slice has data. The second is empty before a late update.
    read(START, START + BLOCK)
    six = START + 2 * BLOCK
    read(START + BLOCK, six)
    with pytest.raises(PipelineStepFailed, match="malformed data"):
        read(six, six + BLOCK, failed=True)
    assert datetime.fromisoformat(marker.read_text()) == six

    def remaining() -> list[tuple[datetime, datetime]]:
        return list(
            bounded(
                datetime.fromisoformat(marker.read_text()) - incremental.OVERLAP, TARGET
            )
        )

    # Another exit after the destination committed but before acknowledgement.
    read(*remaining()[0], ack=False)
    assert datetime.fromisoformat(marker.read_text()) == six
    for interval in remaining():
        read(*interval)
    assert seen[3] == seen[4]
    assert datetime.fromisoformat(marker.read_text()) == TARGET
    read(TARGET, LATER)
    assert len(seen) == 8
    peak = max(scratch)
    scratch.clear()
    serve(control, tables, (START, LATER), pages_for((START, LATER), late=True))
    assert result(root, tables) == result(control, tables)
    assert len(result(root, tables)[0]) == 5
    assert peak > 0 and max(scratch) > 0
    logging.getLogger(__name__).info(
        "%s: %d vs 1 attempts, peak job bytes %d vs %d",
        tables,
        len(seen),
        peak,
        max(scratch),
    )
