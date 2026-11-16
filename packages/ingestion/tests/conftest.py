"""Keep test-session imports out of repeated garbage-collection scans."""

import gc
import os

import pytest

# dlt reads this when it resolves its runtime configuration, so set it before any
# test module builds a pipeline. Fakes then see only source traffic.
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"


def pytest_collection_finish(session: pytest.Session) -> None:
    # Like the transformations suite, keep long-lived imported objects out of
    # full collections while dlt allocates short-lived schemas and resources.
    _ = gc.collect()
    gc.freeze()
    gc.set_threshold(50_000, 20, 20)
