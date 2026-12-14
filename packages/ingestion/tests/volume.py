"""Generated workloads shared by the opt-in comparison and the small regressions."""

import json
import random
import time
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import cast, override
from urllib.parse import parse_qs

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit import progress
from analytics_ingestion.kit.windowed import Metadata, coverage_end, load
from analytics_ingestion.klaviyo import events
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests import klaviyo_fakes as k
from tests import test_order_source as orders
from tests.duckdb_reads import coverage, raw_file
from tests.shopify_fakes import FakeShop, line, order, refund

SEED = 451
ACTIVITY = ["events", "event_attributions", "profiles"]
Sample = dict[str, object]
Row = tuple[object, ...]


def compare(found: Iterable[Row], expected: Iterable[Row]) -> None:
    left, right = Counter(found), Counter(expected)
    assert left == right, ((left - right).total(), (right - left).total())


class Pages(k.FakeKlaviyo):
    """Generate one page at a time. The transport never holds the whole fixture."""

    def __init__(self, count: int, step: str) -> None:
        super().__init__()
        self.count = count
        self.step = step

    @override
    def page(
        self, path: str, query_text: str
    ) -> tuple[Mapping[str, object], str | None]:
        query = parse_qs(query_text)
        if "filter" in query and path == "profiles":
            found, _ = super().page(path, query_text)
            profiles = cast(list[Sample], found["data"])
            for row in profiles:
                row["attributes"] = {"updated": "2025-01-01T00:00:00Z"}
            return found, None
        index = int(query.get("page[cursor]", ["0"])[0])
        listing = path == "profiles"
        assert listing or path == "events"
        size = 100 if listing else 1000
        start = index * size
        end = min(start + size, self.count)
        more = (
            f"https://a.klaviyo.com/api/{path}?page[cursor]={index + 1}"
            if end < self.count
            else None
        )
        if listing:
            if self.step == "truncated" and index == 1:
                return {"data": "truncated"}, None
            return {
                "data": [
                    k.record("profile", f"P{i}")
                    for i in range(start, end)
                    if self.step == "complete" or i % 7
                ]
            }, more
        if self.step == "seed":
            return {
                "data": [
                    k.event(f"E{i}", [], profile=f"P{i}") for i in range(start, end)
                ]
            }, more
        items: list[Sample] = []
        for i in range(start, end):
            row = k.event(
                f"E{i}",
                [f"A{i}"] if i == start else [],
                "PO1" if i == start else "open",
                f"P{i}",
            )
            attributes = cast(Sample, row["attributes"])
            attributes["event_properties"] = {
                "payload": "w" * 256,
                "value": amount(i, self.step),
            }
            items.append(row)
        return {
            "data": items,
            "included": [k.attribution(f"A{start}", f"E{start}")],
        }, more


def amount(i: int, step: str) -> str:
    return "9.25" if i == 0 and step in ("correct", "rebuild") else "8.75"


def check_events(root: Path, count: int, step: str) -> None:
    compare(
        k.rows(
            root,
            "select id, profile_id, event_properties::json->>'value' "
            "from raw_klaviyo.events",
        ),
        ((f"E{i}", f"P{i}", amount(i, step)) for i in range(count)),
    )
    compare(
        k.rows(root, "select id, event_id from raw_klaviyo.event_attributions"),
        ((f"A{i}", f"E{i}") for i in range(0, count, 1000)),
    )
    check_profiles(root, range(0, count, 1000))


def check_profiles(root: Path, ids: Iterable[int]) -> None:
    compare(
        k.rows(root, "select id from raw_klaviyo.profiles"), ((f"P{i}",) for i in ids)
    )


def shop_fixture(count: int, step: str) -> FakeShop:
    shop = FakeShop()
    rng = random.Random(SEED)
    for i in range(count):
        n = 9 if i % 50 == 0 else rng.randint(1, 3)
        if i == 0 and step in ("correct", "rebuild"):
            n -= 1
        shop.add(
            order(
                i + 1,
                total=amount(i, step),
                refunds=[refund(i + 1)] if i % 10 == 0 else [],
            ),
            [line(i * 10 + j + 1, j + 1, "0.333333333") for j in range(n)],
        )
    return shop


def check_orders(root: Path, shop: FakeShop, step: str) -> None:
    compare(
        orders.rows(root, "select order_id, total_price_shop_amount from {s}.orders"),
        ((key, Decimal(amount(i, step))) for i, key in enumerate(shop.orders)),
    )
    compare(
        orders.rows(
            root,
            "select order_id, line_item_id, quantity, "
            "original_unit_price_shop_amount from {s}.orders__lines",
        ),
        (
            (key, child["id"], child["quantity"], Decimal("0.333333333"))
            for key, children in shop.lines.items()
            for child in children
        ),
    )
    compare(
        orders.rows(
            root,
            "select order_id, refund_id, total_refunded_shop_amount "
            "from {s}.orders__refunds",
        ),
        (
            (key, f"gid://shopify/Refund/{i + 1}", Decimal("5.00"))
            for i, key in enumerate(shop.orders)
            if i % 10 == 0
        ),
    )


@dataclass
class SampleRun:
    root: Path
    count: int
    step: str

    def shop(self, result: Sample) -> Metadata:
        start = time.monotonic()
        shop = shop_fixture(self.count, self.step)
        result["setup_ms"] = round((time.monotonic() - start) * 1000)
        report = orders.run(self.root, shop, ["orders"])
        result["requests"] = dict(Counter(shop.calls))
        assert "lines_page" in shop.calls
        check_orders(self.root, shop, self.step)
        return report

    def activity(
        self, result: Sample, patch: pytest.MonkeyPatch, baseline: bool
    ) -> Metadata:
        api = Pages(self.count, self.step).install(patch)
        report = load(KLAVIYO, k.environment(self.root), k.WINDOW, ACTIVITY)
        paths = Counter(api.paths())
        result["requests"] = dict(paths)
        pages = self.count // 1000
        assert paths == {
            "/api/events": pages,
            "/api/profiles": pages if baseline else (pages + 99) // 100,
        }
        check_events(self.root, self.count, self.step)
        return report

    def listing(self, result: Sample, patch: pytest.MonkeyPatch) -> Metadata | None:
        api = Pages(self.count, self.step).install(patch)
        selection = ["profiles"] if self.step == "seed" else ["profile_ids"]
        report = None
        if self.step == "truncated":
            with pytest.raises(PipelineStepFailed, match="malformed data"):
                _ = load(KLAVIYO, k.environment(self.root), k.WINDOW, selection)
        else:
            report = load(KLAVIYO, k.environment(self.root), k.WINDOW, selection)
        result["requests"] = dict(Counter(api.paths()))
        deleted = self.step in ("repair", "replay")
        kept = [i for i in range(self.count) if not deleted or i % 7]
        check_profiles(self.root, kept)
        if self.step != "seed":
            compare(
                k.rows(self.root, "select id from raw_klaviyo.profile_ids"),
                ((f"P{i}",) for i in kept),
            )
        return report


def _end_page(_page: object) -> bool:
    return False


def exercise(root: Path, workload: str, units: int, baseline: bool) -> list[Sample]:
    """One unit: a 1,000-event page, 100 orders, or 1,000 IDs."""
    count = units * (100 if workload == "orders" else 1000)
    steps = (
        ("seed", "complete", "truncated", "repair", "replay")
        if workload == "keys"
        else ("first", "overlap", "correct", "rebuild")
    )
    results: list[Sample] = []
    with pytest.MonkeyPatch.context() as patch:
        if baseline:
            # Model the old page boundary without a second copy of the connector.
            patch.setattr(events, "more_pages", _end_page)
        timed: list[Sample] = []

        def capture(line: str) -> None:
            if line.startswith("Load timing: "):
                timed.append(
                    cast(Sample, json.loads(line.removeprefix("Load timing: ")))
                )

        patch.setattr(progress, "_emit", capture)
        for step in steps:
            folder = root / ("clean" if step == "rebuild" else "retry")
            folder.mkdir(exist_ok=True)
            run = SampleRun(folder, count, step)
            sample: Sample = {"step": step}
            timed.clear()
            if workload == "orders":
                report = run.shop(sample)
            elif workload == "events":
                report = run.activity(sample, patch, baseline)
            else:
                assert workload == "keys"
                report = run.listing(sample, patch)
            [record] = timed
            assert (record["failed_phase"] is not None) == (step == "truncated")
            assert not coverage(raw_file(folder, str(record["source"])))
            if report is not None:
                end = orders.WINDOW[1] if workload == "orders" else k.END
                assert coverage_end(report, end) == end
                sample["rows"] = {
                    k0: v for k0, v in report.items() if k0.endswith("_rows")
                }
            results.append({**sample, **record})
    return results
