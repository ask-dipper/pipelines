"""Raw text becomes a UTC timestamp the same way on both warehouses, whatever
the reader's session zone. DuckDB builds run in the staging tests, in New
York time; no offline test reaches Snowflake, so its branch is rendered
here."""

from collections.abc import Callable
from pathlib import Path
from typing import cast

import jinja2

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


def test_duckdb_reads_an_offset_as_an_instant_and_no_offset_as_utc() -> None:
    assert _render("duckdb__utc_timestamp_from_text", False) == (
        f"case when regexp_matches(raw.at, '{PATTERN}') "
        "then timezone('UTC', cast(raw.at as timestamptz)) "
        "else cast(raw.at as timestamp) end"
    )
    assert "try_cast(raw.at as timestamptz)" in _render(
        "duckdb__utc_timestamp_from_text", True
    )
