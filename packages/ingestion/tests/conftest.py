"""Keep test-session imports out of repeated garbage-collection scans."""

import gc
import os
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Protocol
from urllib.parse import urlsplit

import pytest
import requests
from requests.adapters import HTTPAdapter
from requests.hooks import dispatch_hook

if TYPE_CHECKING:
    from tests.dagster_runs import Shops

# dlt reads this when it resolves its runtime configuration, so set it before any
# test module builds a pipeline. Fakes then see only source traffic.
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"


def pytest_collection_finish(session: pytest.Session) -> None:
    # Like the transformations suite, keep long-lived imported objects out of
    # full collections while dlt allocates short-lived schemas and resources.
    _ = gc.collect()
    gc.freeze()
    gc.set_threshold(50_000, 20, 20)


type Body = str | bytes | Callable[[requests.PreparedRequest], str | bytes]
type Statuses = list[int] | Callable[[requests.PreparedRequest], int]


class ThrottledAdapter(Protocol):
    def __call__(
        self, host: str, body: Body, statuses: Statuses | None = None
    ) -> list[object]: ...


@pytest.fixture
def throttled_adapter(monkeypatch: pytest.MonkeyPatch) -> ThrottledAdapter:
    """Serve ``host`` from dlt's own session, so its retry and timeout apply.

    Each request answers the next of ``statuses`` (200 once they run out, or
    whatever the callable returns) with ``body`` and ``Retry-After: 0``. The
    result lists the timeout every request carried. A request to any other
    host fails the test.
    """

    def install(
        host: str, body: Body, statuses: Statuses | None = None
    ) -> list[object]:
        timeouts: list[object] = []

        def send(
            _: HTTPAdapter, request: requests.PreparedRequest, **kwargs: object
        ) -> requests.Response:
            assert urlsplit(request.url or "").hostname == host
            timeouts.append(kwargs.get("timeout"))
            if callable(statuses):
                status = statuses(request)
            else:
                status = statuses.pop(0) if statuses else 200
            content = body(request) if callable(body) else body
            response = requests.Response()
            response.status_code = status
            response.headers["Retry-After"] = "0"
            response.request = request
            response.url = request.url or ""
            response._content = (  # pyright: ignore[reportPrivateUsage]  # requests has no public setter for a response body.
                content.encode() if isinstance(content, str) else content
            )
            # A real session runs the request's response hooks inside send.
            return dispatch_hook("response", request.hooks, response)

        monkeypatch.setattr(HTTPAdapter, "send", send)
        return timeouts

    return install


@pytest.fixture
def shops() -> Iterator["Shops"]:
    """The fake shops of this test's Dagster runs, empty again afterwards."""
    # Imported here: dlt must read its telemetry setting before it is imported.
    from tests.dagster_runs import Shops

    found = Shops()
    yield found
    found.clear()
