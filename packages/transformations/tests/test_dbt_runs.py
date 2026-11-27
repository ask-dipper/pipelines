import json
from pathlib import Path

from analytics_transformations.dbt_runs import NodeResult, results

BINDER = (
    "Runtime Error in model dim_skus (models/marts/dim_skus.sql)\n"
    '  Binder Error: Values list "v" does not have a column named "updated"\n'
    "  \n  LINE 27: ... on v.updated = p.updated\n"
    "                  ^"
)
CONVERSION = (
    "Runtime Error in model fct_orders (models/marts/fct_orders.sql)\n"
    "  Conversion Error: Could not convert string 'jane@example.com' to INT32"
)


def _results(tmp_path: Path, *items: dict[str, object]) -> list[NodeResult]:
    _ = (tmp_path / "run_results.json").write_text(json.dumps({"results": items}))
    return results(tmp_path)


def test_a_model_the_sql_broke_reports_dbts_error_on_one_line(tmp_path: Path) -> None:
    [found] = _results(
        tmp_path,
        {"unique_id": "model.c.dim_skus", "status": "error", "message": BINDER},
    )

    assert found.error == (
        'Binder Error: Values list "v" does not have a column named "updated" '
        "LINE 27: ... on v.updated = p.updated ^"
    )


def test_an_error_that_may_quote_a_row_reports_only_its_kind(tmp_path: Path) -> None:
    [found] = _results(
        tmp_path,
        {"unique_id": "model.c.fct_orders", "status": "error", "message": CONVERSION},
    )

    assert found.error == (
        "Conversion Error (dbt's message is in the run's log: it may quote a row)"
    )
    assert "jane" not in json.dumps(found.__dict__)


def test_a_node_that_ran_has_no_error(tmp_path: Path) -> None:
    [model, test] = _results(
        tmp_path,
        {"unique_id": "model.c.m", "status": "success", "message": "OK"},
        {"unique_id": "test.c.t", "status": "fail", "message": "Got 3 results"},
    )

    assert model.error is None
    assert test.error is None
