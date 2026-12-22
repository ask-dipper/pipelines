"""Admin GraphQL client with a per-client request, byte and time budget.

A source may read through one client from several threads at once: the
budget and the request stats take a lock. Every ``REPORT_SECONDS`` the client
logs its request stats to ``analytics_ingestion.shopify``, so a long load
shows whether Shopify throttles it or the reads wait on each response.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import NoReturn, cast

from analytics_ingestion.shopify.errors import (
    AccessDenied,
    BudgetExhausted,
    QueryRejected,
    RetryableSourceError,
    ShopifyServerError,
    SourceError,
)
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    load_object,
    objects,
)
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.transport import (
    MAX_RESPONSE_BYTES as MAX_RESPONSE_BYTES,
)
from analytics_ingestion.shopify.transport import (
    HttpResponse as HttpResponse,
)
from analytics_ingestion.shopify.transport import (
    Transport as Transport,
)
from analytics_ingestion.shopify.transport import (
    UrllibTransport as UrllibTransport,
)

# Seconds before each retry of a read, unless Shopify asks for longer; a read
# makes one attempt more than there are delays. Throttled responses (GraphQL
# THROTTLED and HTTP 429) get longer exponential backoff because ShopifyQL
# enforces an unpublished analytical rate limit whose window resets over tens
# of seconds even when the Admin GraphQL leaky bucket reports high capacity.
RETRY_DELAYS = (1.0, 2.0)
THROTTLE_RETRY_DELAYS = (2.0, 4.0, 8.0, 16.0, 32.0)
READ_ATTEMPTS = max(len(RETRY_DELAYS), len(THROTTLE_RETRY_DELAYS)) + 1
# Longest wait for one response, within the client's remaining time budget.
REQUEST_TIMEOUT_SECONDS = 60.0
RETRYABLE_HTTP = {429, 500, 502, 503, 504}
# GraphQL validation codes for a field the API version does not define.
INVALID_FIELD_CODES = frozenset(
    {"undefinedField", "undefinedType", "argumentNotAccepted", "selectionMismatch"}
)
SAFE_ERROR_CODE = re.compile(r"[A-Za-z_]{1,64}")
# Seconds between request-stats lines while a client reads.
REPORT_SECONDS = 60.0

LOG = logging.getLogger("analytics_ingestion.shopify")


def _code_names(codes: Iterable[object]) -> str:
    """Name Shopify error codes in messages; anything else stays out of them."""
    names = {
        code
        if isinstance(code, str) and SAFE_ERROR_CODE.fullmatch(code)
        else "unrecognized"
        for code in codes
        if code is not None
    }
    return ", ".join(sorted(names)) or "none"


@dataclass(frozen=True)
class ExecutionLimits:
    """Runaway guards for one client; not a freshness target."""

    max_requests: int = 5_000
    max_source_bytes: int = 128 * 1024 * 1024
    max_active_seconds: float = 20 * 60


@dataclass
class Budget:
    """Requests, response bytes and active time one client has used.

    ``clock`` and ``sleeper`` are injectable for offline tests.
    """

    limits: ExecutionLimits
    requests_used: int = 0
    bytes_used: int = 0
    clock: Callable[[], float] = time.monotonic
    sleeper: Callable[[float], None] = time.sleep
    started: float = field(default=-1.0)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def __post_init__(self) -> None:
        if self.started < 0:
            self.started = self.clock()

    def remaining_seconds(self, reserve_seconds: float = 0.0) -> float:
        remaining = self.limits.max_active_seconds - (self.clock() - self.started)
        if remaining <= reserve_seconds:
            raise BudgetExhausted("Execution time limit reached")
        return remaining

    def take_request(self) -> None:
        self.remaining_seconds()
        with self._lock:
            if self.requests_used >= self.limits.max_requests:
                raise BudgetExhausted("Request limit reached")
            self.requests_used += 1

    def add_bytes(self, count: int) -> None:
        with self._lock:
            self.bytes_used += count
            used = self.bytes_used
        if used > self.limits.max_source_bytes:
            raise BudgetExhausted("Source data limit reached")

    def wait(self, seconds: float) -> None:
        self.remaining_seconds(reserve_seconds=seconds)
        self.sleeper(seconds)


@dataclass
class RequestStats:
    """Per-path request counts and query cost evidence."""

    requests: dict[str, int] = field(default_factory=dict)
    throttled: int = 0
    # Query cost points from response extensions, for throughput evidence.
    requested_cost: float = 0.0
    actual_cost: float = 0.0
    min_available: float | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record(self, path: str) -> None:
        with self._lock:
            self.requests[path] = self.requests.get(path, 0) + 1

    def record_throttle(self) -> None:
        with self._lock:
            self.throttled += 1

    def summary(self) -> str:
        """The stats as one log line: counts and points, never data."""
        with self._lock:
            paths = ", ".join(
                f"{path} {count}" for path, count in sorted(self.requests.items())
            )
            total = sum(self.requests.values())
            lowest = (
                "unknown"
                if self.min_available is None
                else f"{self.min_available:,.0f}"
            )
            return (
                f"{total} requests ({paths}), throttled {self.throttled}, "
                f"cost {self.requested_cost:,.0f} requested / "
                f"{self.actual_cost:,.0f} actual, lowest available {lowest}"
            )

    def record_cost(self, result: JsonObject) -> None:
        with self._lock:
            self._record_cost(result)

    def _record_cost(self, result: JsonObject) -> None:
        parsed = _cost_status(result)
        if parsed is None:
            return
        values, status = parsed
        requested, actual = (
            values.get("requestedQueryCost"),
            values.get("actualQueryCost"),
        )
        if isinstance(requested, int | float):
            self.requested_cost += requested
        if isinstance(actual, int | float):
            self.actual_cost += actual
        available = status.get("currentlyAvailable")
        if isinstance(available, int | float) and (
            self.min_available is None or available < self.min_available
        ):
            self.min_available = float(available)


def _cost_status(
    result: JsonObject,
) -> tuple[dict[str, object], dict[str, object]] | None:
    extensions = result.get("extensions")
    if not isinstance(extensions, dict):
        return None
    cost = cast(dict[str, object], extensions).get("cost")
    if not isinstance(cost, dict):
        return None
    status = cast(dict[str, object], cost).get("throttleStatus")
    return (
        (cast(dict[str, object], cost), cast(dict[str, object], status))
        if isinstance(status, dict)
        else None
    )


@dataclass
class PointGate:
    """Shopify's query-cost bucket as this client last saw it, shared by every
    thread that reads through the client.

    Before a query is sent, ``admit`` waits until the bucket, refilled at its
    restore rate since the last answer, holds the points that query's path last
    asked for, and reserves them; threads therefore take turns where they would
    otherwise all wake together and be THROTTLED. Each answer sets the level to
    what Shopify reports less the points still reserved by queries in flight,
    so it never runs ahead of Shopify's own count. Until an answer reports the
    bucket, queries go unpaced."""

    clock: Callable[[], float]
    level: float | None = None
    maximum: float = 0.0
    rate: float = 0.0
    at: float = 0.0
    in_flight: float = 0.0
    costs: dict[str, float] = field(default_factory=dict[str, float])
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def admit(self, path: str, wait: Callable[[float], None]) -> float:
        """Reserve the points a query on ``path`` should cost, then wait until
        the bucket would hold them; return them for ``settle``. Reserving first
        queues the threads: each waits behind the points of those before it."""
        with self._lock:
            cost = self.costs.get(path, max(self.costs.values(), default=0.0))
            self.in_flight += cost
            if self.level is None or self.rate <= 0:
                return cost
            now = self.clock()
            level = min(self.maximum, self.level + (now - self.at) * self.rate)
            self.level, self.at = level - min(cost, self.maximum), now
            delay = -self.level / self.rate
        if delay > 0:
            wait(delay)
        return cost

    def settle(self, path: str, reserved: float, result: JsonObject | None) -> None:
        """Release a query's reservation and learn from its answer, if any."""
        with self._lock:
            self.in_flight = max(0.0, self.in_flight - reserved)
            parsed = None if result is None else _cost_status(result)
            if parsed is None:
                return
            cost, status = parsed
            requested = cost.get("requestedQueryCost")
            if isinstance(requested, int | float) and requested > 0:
                self.costs[path] = float(requested)
            available = status.get("currentlyAvailable")
            maximum = status.get("maximumAvailable")
            rate = status.get("restoreRate")
            if not isinstance(available, int | float) or not isinstance(
                rate, int | float
            ):
                return
            self.rate = float(rate)
            self.maximum = (
                float(maximum) if isinstance(maximum, int | float) else float(available)
            )
            self.level, self.at = float(available) - self.in_flight, self.clock()


class ShopifyClient:
    def __init__(
        self,
        shop_domain: str,
        access_token: str,
        budget: Budget,
        transport: Transport | None = None,
    ) -> None:
        self.shop_domain = shop_domain
        self._token = access_token
        self.budget = budget
        self.transport: Transport = transport or UrllibTransport()
        self.stats = RequestStats()
        self._reported = budget.clock()
        self._report_lock = threading.Lock()
        self.gate = PointGate(budget.clock)
        self.url = f"https://{shop_domain}/admin/api/{API_VERSION}/graphql.json"

    def query(
        self,
        document: str,
        variables: Mapping[str, object] | None = None,
        *,
        path: str = "graphql",
    ) -> JsonObject:
        """Return ``data`` of a complete response; partial responses are rejected."""
        body = json.dumps({"query": document, "variables": dict(variables or {})})
        last: SourceError = RetryableSourceError("No attempt made")
        for attempt in range(READ_ATTEMPTS):
            reserved = self.gate.admit(path, self.budget.wait)
            answer: list[JsonObject] = []
            try:
                self.budget.take_request()
                response = self.transport.post(
                    self.url,
                    body.encode(),
                    {
                        "Content-Type": "application/json",
                        "X-Shopify-Access-Token": self._token,
                    },
                    timeout=min(
                        REQUEST_TIMEOUT_SECONDS, self.budget.remaining_seconds()
                    ),
                )
                self.stats.record(path)
                self._report()
                self.budget.add_bytes(len(response.body))
                self.budget.remaining_seconds()
                return self._parse(response, answer)
            except RetryableSourceError as error:
                last = error
                delays = THROTTLE_RETRY_DELAYS if error.throttled else RETRY_DELAYS
                if attempt < len(delays):
                    self.budget.wait(max(delays[attempt], error.wait))
                else:
                    raise
            finally:
                self.gate.settle(path, reserved, answer[0] if answer else None)
        raise last

    def _report(self) -> None:
        """Log the stats when ``REPORT_SECONDS`` have passed since the last line."""
        with self._report_lock:
            now = self.budget.clock()
            if now - self._reported < REPORT_SECONDS:
                return
            self._reported = now
        LOG.info("Shopify %s", self.stats.summary())

    def nodes(
        self, document: str, ids: Sequence[str], *, path: str
    ) -> list[JsonObject | None]:
        """The ``nodes`` of ``document``, which takes ``$ids``, in the order of
        ``ids``; a record that no longer exists reads as None. A response with
        another count or identity fails."""
        data = self.query(document, {"ids": list(ids)}, path=path)
        found = as_list(data.get("nodes"), "nodes")
        if len(found) != len(ids):
            raise SourceError("Direct read returned a different node count")
        result: list[JsonObject | None] = []
        for wanted, node in zip(ids, found, strict=True):
            if node is None:
                result.append(None)
                continue
            item = as_object(node, "node")
            if item.get("id") != wanted:
                raise SourceError("Direct read returned another identity")
            result.append(item)
        return result

    def _parse(self, response: HttpResponse, answer: list[JsonObject]) -> JsonObject:
        """``data`` of ``response``; the parsed body goes into ``answer`` for
        the gate, whether or not the query succeeded."""
        self._check_status(response)
        result = load_object(response.body, "GraphQL response")
        answer.append(result)
        self.stats.record_cost(result)
        errors = result.get("errors")
        if errors:
            self._raise_graphql_errors(result, errors)
        # An exact count or a complete page can still cover the wrong period
        # if Shopify ignored a filter. Diagnostics can echo the input query.
        extensions = as_object(result.get("extensions", {}), "extensions")
        for entry in objects(extensions.get("search", []), "extensions.search"):
            warnings = objects(entry.get("warnings", []), "extensions.search.warnings")
            if warnings:
                # Only report known names: even a field may echo the query.
                fields = [
                    key
                    for key in ("id", "created_at", "updated_at")
                    if any(w.get("field") == key for w in warnings)
                ]
                detail = f" for {', '.join(fields)}" if fields else ""
                raise SourceError(
                    f"Shopify returned a search warning{detail}. Verify the filters"
                )
        return as_object(result.get("data"), "data")

    def _check_status(self, response: HttpResponse) -> None:
        """Raise for any HTTP status or API version other than a served 200."""
        if response.status in RETRYABLE_HTTP:
            wait = 1.0
            if response.retry_after and response.retry_after.isdigit():
                wait = float(response.retry_after)
            throttled = response.status == 429
            if throttled:
                self.stats.record_throttle()
            raise RetryableSourceError(
                f"Shopify HTTP {response.status}", wait, throttled=throttled
            )
        if response.status in {401, 403}:
            raise SourceError(f"Shopify denied access (HTTP {response.status})")
        if response.status != 200:
            raise SourceError(f"Shopify HTTP {response.status}")
        if response.served_version != API_VERSION:
            raise SourceError("Shopify served an unexpected API version")

    def _raise_graphql_errors(self, result: JsonObject, errors: object) -> NoReturn:
        """Raise the error that the response's GraphQL error codes call for."""
        codes = {
            as_object(error.get("extensions", {}), "extensions").get("code")
            for error in objects(errors, "errors")
        }
        if codes == {"THROTTLED"}:
            self.stats.record_throttle()
            raise RetryableSourceError(
                "Shopify throttled the request",
                self._throttle_wait(result),
                throttled=True,
            )
        # A GraphQL read can report the equivalent of HTTP 500 inside a 200.
        # Discard partial data and retry this same page within the original budget.
        if codes == {"INTERNAL_SERVER_ERROR"}:
            raise ShopifyServerError("Shopify reported an internal server error")
        if "ACCESS_DENIED" in codes:
            raise AccessDenied("Shopify denied access to a selected field")
        if codes & INVALID_FIELD_CODES:
            raise QueryRejected("Shopify rejected a selected field")
        raise SourceError(
            f"GraphQL rejected the request (codes: {_code_names(codes)});"
            " inspect query and scopes"
        )

    @staticmethod
    def _throttle_wait(result: JsonObject) -> float:
        parsed = _cost_status(result)
        if parsed is None:
            return 2.0
        cost, status = parsed
        requested = cost.get("requestedQueryCost")
        available, rate = status.get("currentlyAvailable"), status.get("restoreRate")
        if (
            isinstance(requested, int | float)
            and isinstance(available, int | float)
            and isinstance(rate, int | float)
            and rate > 0
        ):
            return max(1.0, (float(requested) - float(available)) / float(rate) + 0.5)
        return 2.0
