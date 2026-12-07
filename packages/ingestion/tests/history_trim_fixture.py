"""Serve Pipelines' deterministic Shopify fixture only on the synthetic stack."""

import os
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import override

from tests.shopify_fakes import FakeShop, order

SHOP = FakeShop()
SHOP.add(order(1, created="2026-01-01T04:30:00Z", updated="2026-01-01T10:00:00Z"))
SHOP.add(order(2, created="2026-01-01T05:00:00Z", updated="2026-01-01T11:00:00Z"))
SHOP.add(order(3, created="2026-01-02T05:00:00Z", updated="2026-01-02T11:00:00Z"))

for number in range(int(os.environ.get("REHEARSAL_EXTRA_ORDERS", "0"))):
    SHOP.add(
        order(
            4 + number, created="2026-01-01T05:00:00Z", updated="2026-01-01T11:00:00Z"
        )
    )


class ShopifyFixture(BaseHTTPRequestHandler):
    @override
    def handle(self) -> None:
        self.raw_requestline = self.rfile.readline(65537)
        if not self.raw_requestline or not self.parse_request():
            return
        if self.command != "POST":
            self.send_error(405)
            return
        if self.headers.get("X-Shopify-Access-Token") != "not-a-real-shopify-key":
            self.send_error(403)
            return
        size = int(self.headers.get("Content-Length", "0"))
        response = SHOP.post(self.path, self.rfile.read(size), {}, 1)
        self.send_response(response.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Shopify-API-Version", response.served_version or "")
        self.end_headers()
        _ = self.wfile.write(response.body)

    @override
    def log_message(self, format: str, *args: object) -> None:
        # Never print fixture requests to the stack logs.
        del format, args


def main() -> None:
    with ThreadingHTTPServer(("", 443), ShopifyFixture) as server:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain("/run/e2e/server.crt", "/run/e2e/server.key")
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
