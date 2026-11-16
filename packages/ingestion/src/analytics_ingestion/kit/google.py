"""Google service-account credentials for the sources that read Google APIs."""

from collections.abc import Mapping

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
