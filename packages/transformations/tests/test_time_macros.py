"""Raw text becomes a UTC timestamp the same way on both warehouses, whatever
the reader's session zone. The DuckDB branch runs here in New York time; no
offline test reaches Snowflake, so its branch is only rendered."""

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import duckdb
import jinja2
import pytest

MACROS = Path(__file__).parents[1] / "dbt" / "macros" / "time.sql"
PATTERN = "[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]*)?)? ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$"


def _render(name: str, try_cast: bool) -> str:
    # dbt's return() ends a macro with a value; rendered, the value is its text.
    template = jinja2.Environment().from_string(
        MACROS.read_text(), globals={"return": str}
    )
    module = template.module
    macro = cast(Callable[[str, bool], object], getattr(module, name))
    return " ".join(str(macro("raw.at", try_cast)).split())


def test_snowflake_reads_an_offset_as_an_instant_and_no_offset_as_utc() -> None:
    assert _render("snowflake__utc_timestamp_from_text", False) == (
        f"case when regexp_like(raw.at, '.*{PATTERN}') "
        "then cast(convert_timezone('UTC', to_timestamp_tz(raw.at)) "
        "as timestamp_ntz) else to_timestamp_ntz(raw.at) end"
    )
    tried = _render("snowflake__utc_timestamp_from_text", True)
    assert "try_to_timestamp_tz(raw.at)" in tried
    assert "else try_to_timestamp_ntz(raw.at)" in tried


@pytest.mark.parametrize(
    ("text", "instant"),
    [
        ("2026-01-02T05:00:00-05:00", datetime(2026, 1, 2, 10, tzinfo=UTC)),
        ("2026-01-02T05:00:00Z", datetime(2026, 1, 2, 5, tzinfo=UTC)),
        ("2026-01-02T05:00:00+0530", datetime(2026, 1, 1, 23, 30, tzinfo=UTC)),
        (
            "2026-01-02T05:00:00.5-05",
            datetime(2026, 1, 2, 10, 0, 0, 500000, tzinfo=UTC),
        ),
        ("2026-01-02 05:00:00", datetime(2026, 1, 2, 5, tzinfo=UTC)),
    ],
)
def test_duckdb_reads_an_offset_as_an_instant_and_no_offset_as_utc(
    text: str, instant: datetime
) -> None:
    # The reader's session zone is not UTC, as in the staging views.
    with duckdb.connect() as db:
        _ = db.execute("set TimeZone = 'America/New_York'")
        for try_cast in (False, True):
            sql = _render("duckdb__utc_timestamp_from_text", try_cast)
            row = db.execute(f"select {sql} from (select ? as at) as raw", [text])
            # Staging stores the UTC instant without a zone.
            assert row.fetchone() == (instant.replace(tzinfo=None),)
