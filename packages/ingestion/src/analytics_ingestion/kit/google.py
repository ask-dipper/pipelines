"""Google service-account credentials for the sources that read Google APIs."""

from collections.abc import Mapping

import requests
from dlt.common.configuration import configspec
from dlt.sources.helpers.rest_client.auth import AuthConfigBase
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from google.oauth2 import service_account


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


@configspec
class GoogleAuth(AuthConfigBase):
    """Adds a bearer token, refreshing the service-account token when due.
    A dlt auth config, so a ``rest_api`` client takes it as well as a
    ``RESTClient``."""

    def __init__(self, credentials: Credentials) -> None:
        super().__init__()
        # Not a configuration field: dlt resolves nothing about it.
        self._credentials = credentials

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        if not self._credentials.valid:
            self._credentials.refresh(Request())  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        self._credentials.apply(request.headers)  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        return request
