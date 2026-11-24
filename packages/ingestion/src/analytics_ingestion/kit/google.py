"""Google service-account credentials for the sources that read Google APIs."""

from collections.abc import Mapping

from dlt.common.configuration import configspec
from dlt.sources.helpers.rest_client.auth import AuthConfigBase
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from requests import PreparedRequest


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
    """Bearer auth for a dlt ``rest_api`` client from Google credentials,
    refreshed whenever the token is due, so a long run never outlives it."""

    def __init__(self, credentials: Credentials) -> None:
        super().__init__()
        # Not a configuration field: dlt resolves nothing about it.
        self._credentials = credentials

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        credentials = self._credentials
        if not credentials.valid:
            credentials.refresh(Request())  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        credentials.apply(request.headers)  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        return request
