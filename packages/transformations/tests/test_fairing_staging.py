"""Fairing comes through staging renamed, typed and keyed. The loader keeps
Fairing's values as text and its times as timestamps; staging gives each value
its real type."""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence, text
from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+stg_fairing__responses", "+stg_fairing__questions")
INVENTORY = (
    Path(__file__).parents[1]
    / "src"
    / "analytics_transformations"
    / "source_fields.json"
)
TIMES = {"inserted_at", "updated_at", "response_provided_at", "published_at"}
RESPONSE = {
    "id": "'r1'",
    "response_id": "'7'",
    "question_id": "'12'",
    "question": "'How did you hear about us?'",
    "question_type": "'single_response'",
    "response": "'Podcast'",
    "other": "'false'",
    "available_responses": """'["Podcast", "Instagram"]'""",
    "clarification_question": "'false'",
    "inserted_at": "timestamptz '2026-01-01 09:00:00+00'",
    "updated_at": "timestamptz '2026-01-02 10:00:00+00'",
    "response_provided_at": "timestamptz '2026-01-01 08:59:59+00'",
    "customer_id": "'5550001'",
    "customer_order_count": "'1'",
    "order_id": "'4440001'",
    "order_total": "'120.50'",
    "order_total_usd": "'120.5'",
    "order_currency_code": "'USD'",
}
QUESTION = {
    "id": "'12'",
    "prompt": "'How did you hear about us?'",
    "allow_other": "'true'",
    "max_responses": "'1'",
    "responses": """'[{"id": 7, "value": "Podcast"}]'""",
    "inserted_at": "timestamptz '2025-01-01 00:00:00+00'",
}


def table(name: str, values: dict[str, str]) -> str:
    """Every column dbt declares for ``name``, set from ``values`` or null."""
    inventory = mapping(read_json(INVENTORY))
    names = [
        text(found)
        for found in sequence(inventory[f"source.analytics_toolkit.fairing.{name}"])
    ]
    empty = {
        found: "cast(null as timestamptz)"
        if found in TIMES
        else "cast(null as varchar)"
        for found in names
    }
    selected = ", ".join(
        f"{values.get(found, empty[found])} as {found}" for found in names
    )
    return f"create table raw_fairing.{name} as select {selected};\n"


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(
            "create schema raw_fairing;\n"
            + table("responses", RESPONSE)
            + table("questions", QUESTION)
            + extra
        )


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "fairing", namespace="fairing")


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "fairing.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select response_id, question_id, answer, answer_option_id, is_other, "
        "answer_options, cast(answered_at as varchar), cast(updated_at as varchar), "
        "customer_order_count, order_total_amount, typeof(order_total_amount) "
        "from fairing_staging.stg_fairing__responses",
    ) == [
        ("r1", 12, "Podcast", 7, False, '["Podcast", "Instagram"]')
        + ("2026-01-01 08:59:59", "2026-01-02 10:00:00", 1)
        + (Decimal("120.5"), "DECIMAL(38,9)")
    ]
    assert rows(
        raw,
        "select question_id, allows_other, max_answers, answer_options, "
        "cast(inserted_at as varchar), published_at "
        "from fairing_staging.stg_fairing__questions",
    ) == [(12, True, 1, '[{"id": 7, "value": "Podcast"}]', "2025-01-01 00:00:00", None)]


def test_a_repeated_response_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "fairing.duckdb"
    write_raw(
        raw, "insert into raw_fairing.responses select * from raw_fairing.responses;"
    )

    with pytest.raises(RuntimeError, match="unique_stg_fairing__responses_response_id"):
        build(raw, monkeypatch)
