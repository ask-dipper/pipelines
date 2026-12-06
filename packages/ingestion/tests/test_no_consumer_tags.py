"""Pipelines behaves the same without Dipper, so no code reads its tags."""

from pathlib import Path

import analytics_ingestion


def test_no_source_names_a_dipper_tag() -> None:
    root = Path(analytics_ingestion.__file__).parent
    naming = [
        str(path.relative_to(root))
        for path in sorted(root.rglob("*.py"))
        if '"dipper/' in path.read_text()
    ]
    assert naming == []
