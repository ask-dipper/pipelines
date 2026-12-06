"""Offline Admin GraphQL client and bulk-file behavior."""

from __future__ import annotations

import gzip
import http.server
import json
import threading
import time
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path

import pytest

from analytics_ingestion.shopify.client import (
    MAX_RESPONSE_BYTES,
    THROTTLE_RETRY_DELAYS,
    Budget,
    ExecutionLimits,
    HttpResponse,
    ShopifyClient,
    UrllibTransport,
)
from analytics_ingestion.shopify.errors import (
    BudgetExhausted,
    ConfigurationError,
    RetryableSourceError,
    SourceError,
)
from analytics_ingestion.shopify.queries import API_VERSION, search_window
from analytics_ingestion.shopify.settings import credentials_from_env
from tests.client_files import serving
from tests.no_sleep import no_sleep


class Replies:
    """Transport returning queued responses or raising queued errors."""

    def __init__(self, replies: list[HttpResponse | Exception]) -> None:
        self.replies = replies
        self.posts = 0

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, body, headers, timeout
        self.posts += 1
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


def ok(payload: object, version: str = API_VERSION) -> HttpResponse:
    return HttpResponse(200, version, None, json.dumps(payload).encode())


def client(transport: Replies, limits: ExecutionLimits | None = None) -> ShopifyClient:
    budget = Budget(limits or ExecutionLimits(), sleeper=no_sleep)
    return ShopifyClient("fixture.myshopify.com", "fixture", budget, transport)


def test_transport_and_throttle_failures_share_three_attempts() -> None:
    throttled = ok({"errors": [{"extensions": {"code": "THROTTLED"}}]})
    transport = Replies(
        [RetryableSourceError("fixture"), throttled, HttpResponse(503, None, "1", b"")]
    )
    shopify = client(transport)
    with pytest.raises(RetryableSourceError):
        shopify.query("query { shop { id } }")
    assert transport.posts == shopify.budget.requests_used == 3
    assert shopify.stats.throttled == 1


def test_throttled_responses_back_off_exponentially_across_six_attempts() -> None:
    # ShopifyQL can throttle even when the Admin GraphQL leaky bucket is full,
    # so _throttle_wait() floors at 1.0s and exponential backoff must dominate.
    throttled = ok(
        {
            "errors": [{"extensions": {"code": "THROTTLED"}}],
            "extensions": {
                "cost": {
                    "requestedQueryCost": 10,
                    "throttleStatus": {
                        "currentlyAvailable": 2000,
                        "restoreRate": 100,
                    },
                }
            },
        }
    )
    waits: list[float] = []
    budget = Budget(ExecutionLimits(), sleeper=waits.append)
    transport = Replies([throttled] * (len(THROTTLE_RETRY_DELAYS) + 1))
    shopify = ShopifyClient("fixture.myshopify.com", "fixture", budget, transport)
    with pytest.raises(RetryableSourceError, match="throttled"):
        shopify.query(
            'query { shopifyqlQuery(query: "FROM sessions") { tableData { rows } } }'
        )
    assert transport.posts == len(THROTTLE_RETRY_DELAYS) + 1
    assert shopify.stats.throttled == len(THROTTLE_RETRY_DELAYS) + 1
    assert waits == list(THROTTLE_RETRY_DELAYS)


def test_throttled_and_429_responses_recover_and_honor_longer_retry_after() -> None:
    waits: list[float] = []
    budget = Budget(ExecutionLimits(), sleeper=waits.append)
    throttled = ok({"errors": [{"extensions": {"code": "THROTTLED"}}]})
    transport = Replies(
        [
            HttpResponse(429, None, "5", b""),
            throttled,
            throttled,
            ok({"data": {"shop": {"id": "gid://shopify/Shop/1"}}}),
        ]
    )
    shopify = ShopifyClient("fixture.myshopify.com", "fixture", budget, transport)
    data = shopify.query("query { shop { id } }")
    assert data == {"shop": {"id": "gid://shopify/Shop/1"}}
    assert transport.posts == 4
    assert shopify.stats.throttled == 3
    assert waits == [5.0, 4.0, 8.0]


def test_partial_errors_denials_and_version_fallback_fail_closed() -> None:
    transport = Replies(
        [
            ok({"data": {"orders": []}, "errors": [{"message": "fixture"}]}),
            ok({"data": None, "errors": [{"extensions": {"code": "ACCESS_DENIED"}}]}),
            ok({"data": {}}, version="2026-07"),
            HttpResponse(403, None, None, b""),
        ]
    )
    shopify = client(transport)
    for message in ("rejected", "denied access", "API version", "HTTP 403"):
        with pytest.raises(SourceError, match=message):
            shopify.query("query")
    assert transport.posts == 4


def test_rejected_request_names_safe_shopify_error_codes_only() -> None:
    def errors(*codes: object) -> HttpResponse:
        return ok({"errors": [{"extensions": {"code": code}} for code in codes]})

    transport = Replies(
        [
            errors("INTERNAL_SERVER_ERROR", "MAX_COST_EXCEEDED"),
            errors("secret token https://example.test"),
            errors(None),
        ]
    )
    shopify = client(transport)
    expected = (
        "codes: INTERNAL_SERVER_ERROR, MAX_COST_EXCEEDED",
        "codes: unrecognized",
        "codes: none",
    )
    for fragment in expected:
        with pytest.raises(SourceError, match=fragment) as raised:
            shopify.query("query")
        assert "secret" not in str(raised.value)


def test_request_and_time_limits_stop_work() -> None:
    shopify = client(Replies([ok({"data": {}})]), ExecutionLimits(max_requests=1))
    shopify.query("query")
    with pytest.raises(BudgetExhausted, match="Request limit"):
        shopify.query("query")

    budget = Budget(ExecutionLimits(max_active_seconds=10), clock=lambda: 0.0)
    with pytest.raises(BudgetExhausted, match="time limit"):
        budget.wait(10)


def test_late_response_cannot_complete_after_the_time_limit() -> None:
    ticks = iter([0.0, 0.0, 0.0, 100.0, 100.0])
    budget = Budget(ExecutionLimits(max_active_seconds=10), clock=lambda: next(ticks))
    shopify = ShopifyClient(
        "fixture.myshopify.com", "fixture", budget, Replies([ok({"data": {}})])
    )
    with pytest.raises(BudgetExhausted):
        shopify.query("query")


def test_window_searches_are_quoted_utc_half_open() -> None:
    start = datetime.fromisoformat("2026-10-05T10:00:00-07:00")
    end = datetime.fromisoformat("2026-10-05T18:00:00+00:00")
    assert search_window("created_at", start, end) == (
        'created_at:>="2026-10-05T17:00:00Z" created_at:<"2026-10-05T18:00:00Z"'
    )
    with pytest.raises(ValueError, match="timezone"):
        search_window("updated_at", datetime(2026, 10, 5), end)  # noqa: DTZ001  # naive on purpose: the window must reject it


def test_configuration_fails_before_any_read_or_write(tmp_path: Path) -> None:
    credentials = tmp_path / "secrets" / "shopify.json"
    credentials.parent.mkdir()
    credentials.write_text(
        json.dumps({"shop_domain": "example.com", "access_token": "x" * 32})
    )
    base = {
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(credentials.parent),
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path),
    }
    with pytest.raises(ConfigurationError, match="ANALYTICS_ENVIRONMENT"):
        credentials_from_env(base, "shopify_orders")
    with pytest.raises(ConfigurationError, match="myshopify"):
        credentials_from_env(
            {**base, "ANALYTICS_ENVIRONMENT": "local"}, "shopify_orders"
        )
    credentials.write_text(
        json.dumps({"shop_domain": "example.myshopify.com", "access_token": "x" * 32})
    )
    with pytest.raises(ConfigurationError, match="SNOWFLAKE_"):
        credentials_from_env(
            {**base, **serving(tmp_path), "ANALYTICS_ENVIRONMENT": "development"},
            "shopify_orders",
        )
    local = credentials_from_env(
        {**base, "ANALYTICS_ENVIRONMENT": "local"}, "shopify_orders"
    )
    assert local.shop_domain == "example.myshopify.com"


def test_graphql_responses_consume_the_source_byte_budget() -> None:
    transport = Replies([ok({"data": {"shop": None}})])
    reader = client(transport, ExecutionLimits(max_source_bytes=1))
    with pytest.raises(BudgetExhausted, match="Source data"):
        reader.query("query { shop { id } }")
    assert reader.budget.bytes_used > 1


def _loopback_handler(
    compressed: bytes, seen_encodings: list[str], client_ports: list[int]
) -> type[http.server.BaseHTTPRequestHandler]:
    def quiet(
        self: http.server.BaseHTTPRequestHandler, fmt: str, *args: object
    ) -> None:
        del self, fmt, args

    def handle_post(self: http.server.BaseHTTPRequestHandler) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length)
        client_ports.append(int(self.client_address[1]))
        seen_encodings.append(self.headers.get("Accept-Encoding", ""))
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/ok")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path == "/too-big":
            body = b"x" * (MAX_RESPONSE_BYTES + 10)
            self.send_response(200)
            self.send_header("X-Shopify-API-Version", API_VERSION)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(200)
        self.send_header("X-Shopify-API-Version", API_VERSION)
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(compressed)))
        self.end_headers()
        self.wfile.write(compressed)

    return type(
        "Handler",
        (http.server.BaseHTTPRequestHandler,),
        {
            "protocol_version": "HTTP/1.1",
            "log_message": quiet,
            "do_POST": handle_post,
        },
    )


def test_transport_reuses_connections_and_decompresses_gzip() -> None:
    seen_encodings: list[str] = []
    client_ports: list[int] = []
    payload = json.dumps({"data": {"shop": {"id": "gid://shopify/Shop/1"}}}).encode()
    handler = _loopback_handler(gzip.compress(payload), seen_encodings, client_ports)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}"
        transport = UrllibTransport()
        headers = {"Content-Type": "application/json"}
        first = transport.post(f"{base}/ok", b"{}", headers, timeout=5.0)
        second = transport.post(f"{base}/ok", b"{}", headers, timeout=5.0)
        redirected = transport.post(f"{base}/redirect", b"{}", headers, timeout=5.0)
        assert first.status == 200
        assert first.served_version == API_VERSION
        assert first.body == payload
        assert second.body == payload
        assert redirected.status == 302
        assert all("gzip" in enc for enc in seen_encodings[:2])
        assert len(set(client_ports[:2])) == 1
        with pytest.raises(SourceError, match="size limit"):
            transport.post(f"{base}/too-big", b"{}", headers, timeout=5.0)
    finally:
        server.shutdown()
        server.server_close()


def test_a_query_waits_for_the_points_it_last_cost() -> None:
    low_bucket = ok(
        {
            "data": {"shop": {"id": "gid://shopify/Shop/1"}},
            "extensions": {
                "cost": {
                    "requestedQueryCost": 500,
                    "actualQueryCost": 300,
                    "throttleStatus": {
                        "maximumAvailable": 2000.0,
                        "currentlyAvailable": 400.0,
                        "restoreRate": 100.0,
                    },
                }
            },
        }
    )
    healthy_bucket = ok(
        {
            "data": {"shop": {"id": "gid://shopify/Shop/1"}},
            "extensions": {
                "cost": {
                    "requestedQueryCost": 500,
                    "actualQueryCost": 300,
                    "throttleStatus": {
                        "maximumAvailable": 20000.0,
                        "currentlyAvailable": 19000.0,
                        "restoreRate": 1000.0,
                    },
                }
            },
        }
    )
    waits: list[float] = []
    now = 100.0
    budget = Budget(ExecutionLimits(), clock=lambda: now, sleeper=waits.append)
    shopify = ShopifyClient(
        "fixture.myshopify.com",
        "fixture",
        budget,
        Replies([healthy_bucket, low_bucket, healthy_bucket]),
    )
    _ = shopify.query("query { shop { id } }")
    assert waits == []
    _ = shopify.query("query { shop { id } }")
    assert waits == []
    # The query asked 500 points and 400 are left, restored at 100 a second.
    _ = shopify.query("query { shop { id } }")
    assert waits == [pytest.approx(1.0)]


def test_a_bucket_that_holds_the_next_querys_cost_does_not_wait() -> None:
    dipping = ok(
        {
            "data": {"shop": {"id": "gid://shopify/Shop/1"}},
            "extensions": {
                "cost": {
                    "requestedQueryCost": 800,
                    "actualQueryCost": 350,
                    "throttleStatus": {
                        "maximumAvailable": 20000.0,
                        "currentlyAvailable": 3000.0,
                        "restoreRate": 1000.0,
                    },
                }
            },
        }
    )
    waits: list[float] = []
    budget = Budget(ExecutionLimits(), clock=lambda: 100.0, sleeper=waits.append)
    shopify = ShopifyClient(
        "fixture.myshopify.com", "fixture", budget, Replies([dipping, dipping])
    )
    _ = shopify.query("query { shop { id } }")
    _ = shopify.query("query { shop { id } }")
    assert waits == []


class LeakyBucket:
    """A transport that charges each query its cost from a bucket that refills
    at ``rate`` points a second, as Shopify's does, and answers THROTTLED when
    the bucket can't cover a query."""

    def __init__(self, maximum: float, rate: float, cost: float) -> None:
        self.maximum, self.rate, self.cost = maximum, rate, cost
        self.level, self.at = maximum, time.monotonic()
        self.throttled = 0
        self.lock = threading.Lock()

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, body, headers, timeout
        with self.lock:
            now = time.monotonic()
            self.level = min(self.maximum, self.level + (now - self.at) * self.rate)
            self.at = now
            refused = self.level < self.cost
            if refused:
                self.throttled += 1
            else:
                self.level -= self.cost
            status = {
                "maximumAvailable": self.maximum,
                "currentlyAvailable": self.level,
                "restoreRate": self.rate,
            }
        cost = {
            "requestedQueryCost": self.cost,
            "actualQueryCost": None if refused else self.cost,
            "throttleStatus": status,
        }
        if refused:
            errors = [{"message": "Throttled", "extensions": {"code": "THROTTLED"}}]
            return ok({"errors": errors, "extensions": {"cost": cost}})
        return ok({"data": {"shop": {"id": "1"}}, "extensions": {"cost": cost}})


def test_eight_readers_share_a_standard_bucket_without_running_out_of_retries() -> None:
    """A 2,000-point bucket restored at 100 a second, run 100 times faster,
    with 8 threads asking 822 points a page: each waits for its points."""
    bucket = LeakyBucket(maximum=2000.0, rate=10_000.0, cost=822.0)
    shopify = ShopifyClient(
        "fixture.myshopify.com", "fixture", Budget(ExecutionLimits()), bucket
    )
    failures: list[Exception] = []

    def read() -> None:
        try:
            for _ in range(3):
                _ = shopify.query("query { shop { id } }", path="orders")
        except (SourceError, BudgetExhausted) as error:
            failures.append(error)

    threads = [threading.Thread(target=read) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert failures == []
    # Only the first round, before any response named the cost, may throttle.
    assert bucket.throttled <= 8
