"""A client repository holding pipe files, and an offline API for them."""

import io
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from dulwich import porcelain
from requests.adapters import HTTPAdapter

TOKEN = "fixture-pipe-token"

PIPE = """
hosts: [api.example.com]
client:
  base_url: https://api.example.com/v1/
  auth: {type: bearer, token: {setting: api_token}}
  paginator: {type: json_link, next_url_path: next}
resource_defaults: {primary_key: id}
resources:
  - name: tickets
    endpoint: {path: tickets, data_selector: data}
"""


def commit(repo: Path, files: dict[str, str]) -> str:
    for name, content in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(content)
    porcelain.add(str(repo), paths=[str(repo / name) for name in files])
    found = porcelain.commit(
        str(repo), message=b"pipe", author=b"Test <t@example.com>", sign=False
    )
    return found.decode()


def client_repo(root: Path) -> Path:
    path = root / "client"
    _ = porcelain.init(str(path))
    return path


class FakeApi:
    """Serves ``/v1/tickets`` as pages of ``per_page`` rows linked by ``next``,
    or answers with ``next`` pointing at ``elsewhere`` when it is set."""

    def __init__(self, rows: int, per_page: int = 100, elsewhere: str = "") -> None:
        self.rows = rows
        self.per_page = per_page
        self.elsewhere = elsewhere
        self.requests: list[requests.PreparedRequest] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> "FakeApi":
        fake = self

        def send(
            _: HTTPAdapter,
            request: requests.PreparedRequest,
            *__: object,
            **___: object,
        ) -> requests.Response:
            return fake.answer(request)

        monkeypatch.setattr(HTTPAdapter, "send", send)
        return self

    def answer(self, request: requests.PreparedRequest) -> requests.Response:
        self.requests.append(request)
        url = urlsplit(request.url or "")
        page = int(parse_qs(url.query).get("page", ["0"])[0])
        start = page * self.per_page
        ids = range(start, min(start + self.per_page, self.rows))
        following = None
        if self.elsewhere:
            following = self.elsewhere
        elif start + self.per_page < self.rows:
            following = f"https://api.example.com/v1/tickets?page={page + 1}"
        response = requests.Response()
        response.request = request
        response.url = request.url or ""
        response.status_code = 200
        response.raw = io.BytesIO(
            json.dumps(
                {
                    "data": [
                        {"id": i, "subject": f"Ticket {i}", "open": i % 2 == 0}
                        for i in ids
                    ],
                    "next": following,
                }
            ).encode()
        )
        return response


class BrokenApi(FakeApi):
    """Answers every request with an error and a body that says why."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(rows=0)
        self.status = status
        self.body = body

    def answer(self, request: requests.PreparedRequest) -> requests.Response:
        self.requests.append(request)
        response = requests.Response()
        response.request = request
        response.url = request.url or ""
        response.status_code = self.status
        response.reason = "Internal Server Error"
        response.raw = io.BytesIO(self.body.encode())
        return response
