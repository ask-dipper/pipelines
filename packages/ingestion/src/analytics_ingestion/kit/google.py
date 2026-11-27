"""Google service-account credentials for the sources that read Google APIs."""

from collections.abc import Mapping

import requests
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from requests.auth import AuthBase


def service_account_credentials(
    info: Mapping[str, object], scope: str, what: str
) -> service_account.Credentials:
    """A credential from a service-account key, scoped only to ``scope``.
    Errors name ``what``, such as the settings field, never the key."""
    try:
        return service_account.Credentials.from_service_account_info(  # pyright: ignore[reportUnknownMemberType]  # SDK factory lacks typed kwargs.
            info, scopes=[scope]
        )
    except Exception:  # noqa: BLE001  # wraps any SDK failure in a ValueError that omits the key
        raise ValueError(f"{what}: service-account credential is invalid") from None


class GoogleAuth(AuthBase):
    """Adds a bearer token, refreshing the service-account token when due."""

    def __init__(self, credentials: Credentials) -> None:
        self.credentials = credentials

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        if not self.credentials.valid:
            self.credentials.refresh(Request())  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        self.credentials.apply(request.headers)  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        return request
