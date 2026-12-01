import json
from pathlib import Path

from analytics_transformations.dbt_runs import NodeResult, failure_reason, results


def _write_results(target: Path, items: list[dict[str, object]]) -> None:
    target.mkdir(parents=True, exist_ok=True)
    _ = (target / "run_results.json").write_text(json.dumps({"results": items}))


def test_a_node_that_did_not_succeed_keeps_dbts_message(tmp_path: Path) -> None:
    contract = (
        "\x1b[31mCompilation Error in model dim_skus\x1b[0m\n"
        "  This model has an enforced contract that failed.\n"
        "  | column_name | definition_type | contract_type | mismatch_reason |\n"
        "  | sku_count   | BIGINT          | INTEGER       | data type mismatch |"
    )
    _write_results(
        tmp_path,
        [
            {
                "unique_id": "model.client.dim_skus",
                "status": "error",
                "message": contract,
                "adapter_response": {},
            },
            {
                "unique_id": "model.client.fct_orders",
                "status": "success",
                "message": "OK created sql table model main.fct_orders",
                "adapter_response": {"rows_affected": 3},
            },
        ],
    )

    failed, built = results(tmp_path)

    assert failed.message is not None
    assert failed.message.startswith("Compilation Error in model dim_skus")
    assert "sku_count | BIGINT | INTEGER | data type mismatch" in failed.message
    assert "\x1b" not in failed.message
    assert built == NodeResult("model.client.fct_orders", "success", 3, None, None)


def test_a_long_message_is_cut(tmp_path: Path) -> None:
    _write_results(
        tmp_path,
        [{"unique_id": "model.client.x", "status": "error", "message": "x" * 9000}],
    )

    [node] = results(tmp_path)

    assert node.message == "x" * 4000


def test_a_failure_reason_names_every_failed_node_before_their_messages() -> None:
    nodes = [
        NodeResult(
            "model.client.dim_skus", "error", None, None, "Binder Error: no sku"
        ),
        NodeResult("test.client.unique_dim_skus_sku", "skipped", None, None, "skip"),
        NodeResult("model.client.fct_orders", "success", 3, None, None),
        NodeResult("model.client.dim_days", "error", None, None, "x" * 3000),
        NodeResult("test.client.not_null_x", "fail", None, 4, None),
    ]

    reason = failure_reason("dbt build failed with exit code 1", nodes)

    assert reason.startswith(
        "dbt build failed with exit code 1; failed: model.client.dim_skus, "
        "model.client.dim_days, test.client.not_null_x; "
        "model.client.dim_skus: Binder Error: no sku; model.client.dim_days: xxx"
    )
    assert failure_reason("dbt build failed with exit code 1", []) == (
        "dbt build failed with exit code 1"
    )
