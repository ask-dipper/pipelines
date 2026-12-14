"""The opt-in rehearsal at fixture size, including the equality oracle."""

from pathlib import Path

import pytest

from tests.volume import compare, exercise


@pytest.mark.parametrize("workload", ["events", "orders", "keys"])
def test_replay_converges(tmp_path: Path, workload: str) -> None:
    samples = exercise(tmp_path, workload, 2, False)
    assert [s["step"] for s in samples] == (
        ["seed", "complete", "truncated", "repair", "replay"]
        if workload == "keys"
        else ["first", "overlap", "correct", "rebuild"]
    )
    assert all(s["total_ms"] is not None for s in samples)


def test_a_missing_child_or_changed_amount_invalidates_the_run() -> None:
    expected = [("a", 1225), ("a", 1225), ("b", 875)]
    for wrong in (expected[1:], [*expected[:2], ("b", 874)]):
        with pytest.raises(AssertionError):
            compare(wrong, expected)
        with pytest.raises(AssertionError):
            compare(expected, wrong)
