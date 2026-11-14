"""The GA4 Data API v1beta over HTTPS, with explicit read-only credentials.

Only ``runReport`` and ``getMetadata`` are called. Rate limits (429) and
server errors get at most four bounded retries that honour ``Retry-After``;
then the run fails with Google's message. Each response has a 10-second
connect and 120-second read timeout.
"""

import json
from collections.abc import Mapping
from typing import Protocol, cast

import requests
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://analyticsdata.googleapis.com/v1beta"
READONLY_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"
TIMEOUT = (10, 120)
RETRY = Retry(
    total=4,
    status_forcelist=(429, 500, 502, 503, 504),
    # runReport is a read, so retrying its POST is safe.
    allowed_methods=None,
    backoff_factor=2,
    respect_retry_after_header=True,
    raise_on_status=False,
)


class Api(Protocol):
    def run_report(self, body: Mapping[str, object]) -> dict[str, object]: ...

    def metadata(self) -> dict[str, object]: ...


def retrying[S: requests.Session](session: S) -> S:
    session.mount("https://", HTTPAdapter(max_retries=RETRY))
    session.mount("http://", HTTPAdapter(max_retries=RETRY))
    return session


def credentials_from_info(info: Mapping[str, object]) -> service_account.Credentials:
    """A service-account credential scoped only to analytics.readonly."""
    try:
        return service_account.Credentials.from_service_account_info(  # pyright: ignore[reportUnknownMemberType]  # SDK factory lacks typed kwargs.
            info, scopes=[READONLY_SCOPE]
        )
    except Exception:
        raise ValueError("ga4.json service_account is not a valid credential") from None


class HttpApi:
    """One property's Data API. Tests pass a plain session and a local URL."""

    def __init__(
        self, session: requests.Session, property_id: str, base_url: str = BASE_URL
    ) -> None:
        self.session = session
        self.url = f"{base_url}/properties/{property_id}"

    @classmethod
    def connect(cls, info: Mapping[str, object], property_id: str) -> "HttpApi":
        session = AuthorizedSession(credentials_from_info(info))
        return cls(retrying(session), property_id)

    def run_report(self, body: Mapping[str, object]) -> dict[str, object]:
        return self._call("runReport", "POST", f"{self.url}:runReport", body)

    def metadata(self) -> dict[str, object]:
        return self._call("getMetadata", "GET", f"{self.url}/metadata", None)

    def _call(
        self, name: str, method: str, url: str, body: Mapping[str, object] | None
    ) -> dict[str, object]:
        try:
            response = self.session.request(
                method,
                url,
                data=None if body is None else json.dumps(body),
                headers={"Content-Type": "application/json"},
                timeout=TIMEOUT,
                allow_redirects=False,
            )
        except (GoogleAuthError, requests.RequestException) as error:
            raise ValueError(f"GA4 {name} failed: {type(error).__name__}") from None
        try:
            payload: object = response.json()  # pyright: ignore[reportAny]  # Parsed below.
        except ValueError:
            payload = None
        if response.status_code != 200:
            raise ValueError(
                f"GA4 {name} failed: HTTP {response.status_code}: {_message(payload)}"
            )
        if not isinstance(payload, dict):
            raise ValueError(f"GA4 {name} returned a response that is not an object")
        return cast(dict[str, object], payload)


def _message(payload: object) -> str:
    """Google's error message, which names the cause but holds no credential."""
    if isinstance(payload, dict):
        error = cast(dict[str, object], payload).get("error")
        if isinstance(error, dict):
            message = cast(dict[str, object], error).get("message")
            if isinstance(message, str):
                return message
    return json.dumps(payload)[:200] if payload is not None else "no message"
