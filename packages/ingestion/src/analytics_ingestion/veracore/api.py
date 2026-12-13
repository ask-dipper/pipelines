"""VeraCore's Public.Api: its address, sign-in and error answers."""

from collections.abc import Mapping
from typing import cast

from dlt.sources.helpers.requests import Client
from requests import Response

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.redaction import redact, redact_request
from analytics_ingestion.kit.settings_file import SettingsFile, text_value

REQUEST_TIMEOUT_SECONDS = 180


def base_url(host: str) -> str:
    return f"https://{host}/VeraCore/Public.Api/"


def session() -> Client:
    return Client(request_timeout=REQUEST_TIMEOUT_SECONDS, raise_for_status=False)


def sign_in(env: Mapping[str, str], file: SettingsFile) -> str:
    """A bearer token for the web service user. Errors never repeat a secret."""
    settings = file.read(env)
    password = text_value(settings, "password")
    response = session().session.post(
        base_url(text_value(settings, "host")) + "api/Login",
        json={
            "userName": text_value(settings, "username"),
            "password": password,
            "systemId": text_value(settings, "system_id"),
        },
    )
    if not response.ok:
        raise ValueError(f"VeraCore sign-in failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json()))
    token = None if body is None else body.get("Token")
    if not isinstance(token, str) or not token:
        error = None if body is None else body.get("Error")
        reason = redact(str(error or "no token returned"), [password])
        raise ValueError(f"VeraCore sign-in failed: {reason}")
    return token


def error(response: Response) -> object:
    body = json_object(cast(object, response.json()))
    return None if body is None else body.get("Error") or body.get("error")


def refuse_errors(response: Response, *_: object, **__: object) -> Response:
    """Fail on an answer whose ``Error`` is set, which VeraCore sends with 200."""
    if found := error(response):
        detail = f"VeraCore {response.request.path_url} failed: {found}"
        raise ValueError(redact_request(detail, response.request))
    return response
