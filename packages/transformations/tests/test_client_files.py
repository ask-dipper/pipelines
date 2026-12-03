"""The committed client that lists every source follows the declarations."""

import os

from tests.client_files import ALL_SOURCES, all_sources


def test_the_client_of_every_source_is_built_from_the_samples() -> None:
    expected = all_sources()
    if os.environ.get("UPDATE_ALL_SOURCES"):
        _ = ALL_SOURCES.write_text(expected)
    assert ALL_SOURCES.read_text() == expected
