"""Gorgias comes through staging renamed and keyed, with UTC instants, and
without the records Gorgias's delete events name."""

from pathlib import Path
from typing import cast

import duckdb
import pytest
import yaml

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_gorgias__tickets",
    "+stg_gorgias__messages",
    "+stg_gorgias__customers",
    "+stg_gorgias__events",
    "+stg_gorgias__merges",
    "+stg_gorgias__satisfaction_surveys",
    "+stg_gorgias__users",
    "+stg_gorgias__teams",
    "+stg_gorgias__tags",
)
SOURCES = Path(__file__).parents[1] / "dbt/models/staging/gorgias/_gorgias__sources.yml"
TYPES = {"timestamp with time zone": "timestamptz"}
READ = "timestamptz '2026-01-11 12:00:00+00'"
# Each table's rows: the columns set, the rest null.
ROWS: dict[str, list[dict[str, str]]] = {
    "tickets": [
        {
            "id": str(key),
            "status": "'closed'",
            "customer__id": "71",
            "tags": """'[{"id": 1, "name": "refund"}]'""",
            "created_datetime": "timestamptz '2026-01-01 08:30:00+00'",
            "updated_datetime": "timestamptz '2026-01-02 09:00:00.25+00'",
            "trashed_datetime": "null" if key != 3 else READ,
        }
        for key in (1, 2, 3)
    ],
    "messages": [
        {"id": "11", "ticket_id": "1", "public": "false"},
        {"id": "12", "ticket_id": "1"},
        {"id": "13", "ticket_id": "1", "deleted_datetime": READ},
        # Ticket 2 was merged into 4, then 4 into 1.
        {"id": "21", "ticket_id": "2"},
    ],
    "customers": [{"id": "71", "email": "'ada@example.com'"}, {"id": "72"}],
    "events": [
        # Ticket 2 was merged into 4 and 4 into 1; customer 72 into 71.
        {"id": "901", "type": "'ticket-deleted'", "object_id": "2"},
        {"id": "902", "type": "'ticket-message-deleted'", "object_id": "12"},
        {"id": "903", "type": "'customer-deleted'", "object_id": "72"},
        {"id": "904", "type": "'ticket-closed'", "object_id": "1"},
        {
            "id": "905",
            "type": "'ticket-merged'",
            "object_type": "'Ticket'",
            "object_id": "4",
            "data__source_ticket__id": "2",
            "created_datetime": "timestamptz '2026-01-05 10:00:00+00'",
        },
        {
            "id": "906",
            "type": "'ticket-merged'",
            "object_type": "'Ticket'",
            "object_id": "1",
            "data__source_ticket__id": "4",
            "created_datetime": "timestamptz '2026-01-06 10:00:00+00'",
        },
        {
            "id": "907",
            "type": "'customer-merged'",
            "object_type": "'Customer'",
            "object_id": "71",
            "data__source_customer_id": "72",
        },
        # Survey 31 was sent, then answered after its row was read.
        {
            "id": "908",
            "type": "'satisfaction-survey-sent'",
            "object_id": "31",
            "created_datetime": "timestamptz '2026-01-09 10:00:00+00'",
        },
        {
            "id": "909",
            "type": "'satisfaction-survey-responded'",
            "object_id": "31",
            "data__score": "4",
            "data__body_text": "'Quick reply.'",
            "created_datetime": "timestamptz '2026-01-10 10:00:00+00'",
        },
    ],
    "satisfaction_surveys": [
        {"id": "31", "ticket_id": "2", "customer_id": "72", "score": "null"}
    ],
    "users": [{"id": "5", "role__name": "'agent'", "active": "true"}],
    "teams": [{"id": "3", "name": "'Support'"}],
    "tags": [
        {"id": "1", "name": "'refund'", "usage": "10"},
        {"id": "2", "name": "'old'", "deleted_datetime": READ},
    ],
}


def raw_tables() -> dict[str, dict[str, str]]:
    """Each raw table's columns and DuckDB types, as dbt declares them."""
    found = cast(dict[str, object], yaml.safe_load(SOURCES.read_text()))
    [source] = cast(list[dict[str, object]], found["sources"])
    return {
        str(table["name"]): {
            str(column["name"]): TYPES.get(
                str(column["data_type"]), str(column["data_type"])
            )
            for column in cast(list[dict[str, object]], table["columns"])
        }
        for table in cast(list[dict[str, object]], source["tables"])
    }


def write_raw(raw: Path, extra: str = "") -> None:
    statements = ["create schema raw_gorgias;"]
    for table, columns in raw_tables().items():
        declared = ", ".join(f"{name} {kind}" for name, kind in columns.items())
        statements.append(f"create table raw_gorgias.{table} ({declared});")
        for row in ROWS[table]:
            values = {**row, "_synced_at": READ}
            statements.append(
                f"insert into raw_gorgias.{table} ({', '.join(values)}) "
                f"values ({', '.join(values.values())});"
            )
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("\n".join(statements) + extra)


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "gorgias", namespace="gorgias")


def test_records_come_through_renamed_with_utc_instants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "gorgias.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select ticket_id, status, customer_id, tags->0->>'name', is_trashed, "
        "cast(created_at as varchar), cast(updated_at as varchar), "
        "typeof(updated_at), cast(source_last_seen_at as varchar) "
        "from gorgias_staging.stg_gorgias__tickets order by 1",
    ) == [
        (1, "closed", 71, "refund", False, "2026-01-01 08:30:00")
        + ("2026-01-02 09:00:00.25", "TIMESTAMP", "2026-01-11 12:00:00"),
        (3, "closed", 71, "refund", True, "2026-01-01 08:30:00")
        + ("2026-01-02 09:00:00.25", "TIMESTAMP", "2026-01-11 12:00:00"),
    ]
    # The survey takes its answer from its events, and its ticket and
    # customer from the merges.
    assert rows(
        raw,
        "select survey_id, ticket_id, customer_id, score, comment_text, "
        "cast(sent_at as varchar), cast(scored_at as varchar) "
        "from gorgias_staging.stg_gorgias__satisfaction_surveys",
    ) == [
        (31, 1, 71, 4, "Quick reply.", "2026-01-09 10:00:00") + ("2026-01-10 10:00:00",)
    ]
    assert rows(
        raw,
        "select user_id, user_role, is_active from gorgias_staging.stg_gorgias__users",
    ) == [(5, "agent", True)]
    assert rows(
        raw, "select team_id, team_name from gorgias_staging.stg_gorgias__teams"
    ) == [(3, "Support")]
    assert rows(raw, "select count(*) from gorgias_staging.stg_gorgias__events") == [
        (9,)
    ]
    # A merge chain ends at the last survivor.
    assert rows(
        raw,
        "select object_type, merged_id, survivor_id "
        "from gorgias_staging.stg_gorgias__merges order by 1 desc, 2",
    ) == [("Ticket", 2, 1), ("Ticket", 4, 1), ("Customer", 72, 71)]


def test_a_record_gorgias_deleted_is_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "gorgias.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    # Ticket 2 was merged away and deleted; the trashed ticket 3 stays.
    assert rows(
        raw, "select ticket_id from gorgias_staging.stg_gorgias__tickets order by 1"
    ) == [(1,), (3,)]
    # Message 12 was deleted and 13 has a delete time; 21 moved with its
    # ticket's merges to ticket 1.
    assert rows(
        raw,
        "select message_id, ticket_id, original_ticket_id, is_public "
        "from gorgias_staging.stg_gorgias__messages order by 1",
    ) == [(11, 1, 1, False), (21, 1, 2, None)]
    assert rows(
        raw, "select customer_id, email from gorgias_staging.stg_gorgias__customers"
    ) == [(71, "ada@example.com")]
    assert rows(raw, "select tag_id from gorgias_staging.stg_gorgias__tags") == [(1,)]
    # Raw keeps the deleted rows.
    assert rows(raw, "select count(*) from raw_gorgias.tickets") == [(3,)]


def test_a_repeated_key_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "gorgias.duckdb"
    write_raw(raw, "insert into raw_gorgias.teams select * from raw_gorgias.teams;")

    with pytest.raises(RuntimeError, match="unique_stg_gorgias__teams_team_id"):
        build(raw, monkeypatch)
