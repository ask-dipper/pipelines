"""Meta's Graph API answers: its error text, its JSON and lookups by id."""

from collections.abc import Collection, Mapping
from typing import cast

import requests
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.redaction import redact_request
from analytics_ingestion.meta_ads.fields import Fields

# Meta's throttling error codes; the request may succeed later.
THROTTLED = {4, 17, 32, 613, *range(80000, 80015)}
# Meta's codes for a passing fault on its side, sent even with HTTP 400.
TRANSIENT = {1, 2}
# Meta's code/subcode for an object this token cannot read or that no longer exists.
UNREADABLE = 100
UNREADABLE_SUBCODE = 33

Row = dict[str, object]


class MetaApiError(RuntimeError):
    """Meta rejected a request; the message is Meta's, without the request URL."""

    def __init__(
        self,
        message: str,
        code: object = None,
        subcode: object = None,
        *,
        http_status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code: object = code
        self.subcode: object = subcode
        self.http_status = http_status


class MetaRateLimit(MetaApiError):
    """Meta explicitly limited requests rather than denying access."""


def body(response: requests.Response) -> object:
    """Meta's JSON body, or None when the body is not JSON."""
    try:
        value = cast(object, response.json())
    except ValueError:
        return None
    return value


def record(value: object, what: str) -> Row:
    row = json_object(value)
    if row is None:
        raise MetaApiError(f"Meta returned {what} that is not a JSON object")
    return row


def keep(row: Mapping[str, object], fields: Fields) -> Row:
    return {name: row.get(name) for name in fields}


def error_fields(response: requests.Response) -> Row | None:
    """Meta's ``error`` object, when the body has one."""
    return json_object((json_object(body(response)) or {}).get("error"))


def check(response: requests.Response) -> None:
    """Raise Meta's own error text, which dlt hides by default."""
    if response.ok:
        return
    fields = error_fields(response)
    if fields is None:
        failure = MetaRateLimit if response.status_code == 429 else MetaApiError
        raise failure(
            f"Meta API returned HTTP {response.status_code}",
            http_status=response.status_code,
        )
    code = fields.get("code")
    subcode = fields.get("error_subcode")
    message = (
        f"Meta API returned HTTP {response.status_code}: {fields.get('message')} "
        f"(code {code}, subcode {subcode}, "
        f"trace {fields.get('fbtrace_id')})"
    )
    message = redact_request(message, response.request)
    if code in THROTTLED or response.status_code == 429:
        message += ". Meta is throttling this ad account; retry the window later"
        raise MetaRateLimit(message, code, subcode, http_status=response.status_code)
    raise MetaApiError(message, code, subcode, http_status=response.status_code)


def transient(response: requests.Response | None, _: BaseException | None) -> bool:
    """Whether dlt should retry ``response``: Meta's passing faults."""
    if response is None or response.ok:
        return False
    fields = error_fields(response)
    return fields is not None and fields.get("code") in TRANSIENT


def checked(session: requests.Session) -> requests.Session:
    """Check each final response after dlt's retries of 429 and 5xx answers.

    A response hook would run inside each attempt and stop those retries."""
    send = session.send

    def send_checked(
        request: requests.PreparedRequest, **kwargs: object
    ) -> requests.Response:
        response = send(request, **kwargs)
        check(response)
        return response

    session.send = send_checked
    return session


def by_id(
    client: RESTClient, table: str, ids: Collection[str], fields: Fields
) -> list[Row]:
    """The objects named by ``ids``, read one node at a time (Meta deprecated
    ``?ids=`` in v26.0+); an object Meta will not show (code 100, subcode 33)
    is left out, while other errors fail the load."""
    params = {"fields": ",".join(fields)}
    found: list[Row] = []
    for one in ids:
        try:
            response = client.get(one, params=params, hooks={"response": []})
        except MetaApiError as error:
            if error.code == UNREADABLE and error.subcode == UNREADABLE_SUBCODE:
                continue
            raise
        found.append(record(body(response), f"a {table} row"))
    return found
