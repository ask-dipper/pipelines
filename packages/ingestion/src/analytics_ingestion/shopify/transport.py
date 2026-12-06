"""Pooled keep-alive HTTPS transport for Shopify Admin GraphQL requests."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

import urllib3
from urllib3.exceptions import HTTPError as Urllib3Error

from analytics_ingestion.shopify.errors import RetryableSourceError, SourceError

MAX_RESPONSE_BYTES = 16 * 1024 * 1024
# Keep-alive connections per host: above the 36 order readers (8 listers,
# 12 completion and 16 ID workers) that can share one client.
POOL_SIZE = 40
READ_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True)
class HttpResponse:
    status: int
    served_version: str | None
    retry_after: str | None
    body: bytes


class Transport(Protocol):
    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse: ...


class UrllibTransport:
    """Pooled keep-alive HTTPS transport with gzip; bounded body, no redirects."""

    def __init__(self, pool_size: int = POOL_SIZE) -> None:
        self._pool = urllib3.PoolManager(num_pools=4, maxsize=pool_size, retries=False)

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        try:
            response = self._pool.request(
                "POST",
                url,
                body=body,
                headers={"Accept-Encoding": "gzip, deflate", **headers},
                timeout=timeout,
                redirect=False,
                preload_content=False,
            )
        except (Urllib3Error, TimeoutError, ConnectionError, OSError):
            raise RetryableSourceError("Shopify transport failure") from None
        oversized = False
        try:
            status = int(response.status)
            if status != 200:
                retry = response.headers.get("Retry-After")
                response.drain_conn()
                return HttpResponse(status, None, retry, b"")
            raw = self._read_bounded(response)
            return HttpResponse(
                status, response.headers.get("X-Shopify-API-Version"), None, raw
            )
        except SourceError:
            oversized = True
            raise
        except (Urllib3Error, TimeoutError, ConnectionError, OSError):
            oversized = True
            raise RetryableSourceError("Shopify transport failure") from None
        finally:
            response.close() if oversized else response.release_conn()

    @staticmethod
    def _read_bounded(response: urllib3.BaseHTTPResponse) -> bytes:
        chunks: list[bytes] = []
        total = 0
        for chunk in response.stream(READ_CHUNK_BYTES, decode_content=True):
            total += len(chunk)
            if total > MAX_RESPONSE_BYTES:
                raise SourceError("GraphQL response exceeds size limit")
            chunks.append(chunk)
        return b"".join(chunks)
