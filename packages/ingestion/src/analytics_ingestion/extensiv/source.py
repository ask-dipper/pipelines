"""Extensiv orders, receipts and stock for one window (ADR 0058).

``source(name, settings)`` is the source's public interface for one
client.yaml connection, ``extensiv.<name>`` (ADR 0067): one warehouse
account, read with the REST API client in ``extensiv_<name>.json`` and
loaded into ``raw_extensiv_<name>``. Its manifest is ``TABLES``; callers use
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` signs in once (``POST AuthServer/api/Token``, client credentials
for the account's user) and is then a dlt ``rest_api`` config for
Extensiv's lists:

* Orders and receivers by last-modified time, with their lines (and an
  order's packages) as nested tables, merged on their IDs. Extensiv filters
  by whole days of the facility's clock, so a window asks for every
  facility day it touches, ``[first day 00:00, last day + 1 00:00)``
  (``kit.windowed.read_days``). Reading a window twice is harmless.
* Stock is a snapshot of each item's quantities, read in full and replaced.
  Extensiv cannot filter it by customer, and its rows name none, so it is
  read only when the account's user sees this one customer.

Every request names the connection's customer and facility, and a record of
any other fails the read before anything loads. Lists page by ``pgnum``
until ``totalResults`` is reached, sorted by ID so pages do not shift.
Extensiv writes times in the facility's zone without an offset; each is
converted to UTC (an hour that a fall-back repeats reads as its first).
Only the columns ``tables`` declares load: names, streets and notes are
dropped before dlt sees them. dlt retries 429s and server errors; any other
error answer fails the read.
"""

import base64
import math
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from typing import cast
from zoneinfo import ZoneInfo

from analytics_client_config import ExtensivConnection
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import BasePaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.extensiv.source_declaration import SETTINGS
from analytics_ingestion.extensiv.tables import (
    CUSTOMER,
    CUSTOMER_REL,
    FACILITY,
    SPECS,
    STOCK,
)
from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.rest import Row, TableSpec, resource
from analytics_ingestion.kit.schema import Fields
from analytics_ingestion.kit.settings_file import SettingsFile, text_value

SOURCE = "extensiv"
BASE_URL = "https://secure-wms.com/"
PAGE_SIZE = 500
REQUEST_TIMEOUT_SECONDS = 180
HAL = "application/hal+json"
# What each list sorts by, so a page does not shift while the next is read.
# Extensiv refuses to sort stock, which fits on a page or two.
SORT = {"orders": "readOnly.orderId", "receivers": "readOnly.receiverId"}
# What a windowed list also asks for: its lines and, for orders, packages.
DETAIL = {
    "orders": {"detail": "All", "itemdetail": "All"},
    "receivers": {"detail": "All", "itemDetail": "All"},
}
# The field orders and receivers are windowed on, as RQL names it.
MODIFIED = "readOnly.lastModifiedDate"
TABLES = tuple(spec.manifest for spec in SPECS)


def source(name: str, connection: ExtensivConnection) -> windowed.WindowedSource:
    """Connection ``name``'s warehouse account, as client.yaml lists it."""
    settings = SETTINGS.connection(name)

    def window(
        env: Mapping[str, str], start: datetime, end: datetime
    ) -> windowed.WindowRead:
        reader = partial(read, env, settings, connection)
        return windowed.read_days(reader, start, end, connection.time_zone)

    return windowed.WindowedSource(f"{SOURCE}.{name}", TABLES, window)


def session() -> Client:
    return Client(request_timeout=REQUEST_TIMEOUT_SECONDS, raise_for_status=False)


def sign_in(env: Mapping[str, str], file: SettingsFile) -> str:
    """A bearer token for the account's user. Errors never repeat a secret."""
    settings = file.read(env)
    basic = base64.b64encode(
        f"{text_value(settings, 'client_id')}:"
        f"{text_value(settings, 'client_secret')}".encode()
    ).decode()
    response = session().session.post(
        BASE_URL + "AuthServer/api/Token",
        headers={"Authorization": f"Basic {basic}", "Accept": "application/json"},
        json={
            "grant_type": "client_credentials",
            "user_login_id": text_value(settings, "user_login_id"),
        },
    )
    if not response.ok:
        raise ValueError(f"Extensiv sign-in failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json()))
    token = None if body is None else body.get("access_token")
    if not isinstance(token, str) or not token:
        raise ValueError("Extensiv sign-in failed: no token returned")
    return token


def visible_customers(token: str) -> set[int]:
    """The customer IDs the signed-in user can see."""
    response = session().session.get(
        BASE_URL + "customers",
        headers={"Authorization": f"Bearer {token}", "Accept": HAL},
        params={"pgsiz": 100, "pgnum": 1},
    )
    if not response.ok:
        raise ValueError(f"Extensiv customers failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json())) or {}
    embedded = json_object(body.get("_embedded")) or {}
    found = embedded.get(CUSTOMER_REL)
    records = cast(list[object], found) if isinstance(found, list) else []
    seen: set[int] = set()
    for record in records:
        read_only = json_object((json_object(record) or {}).get("readOnly")) or {}
        if isinstance(customer := read_only.get("customerId"), int):
            seen.add(customer)
    return seen


def read(
    env: Mapping[str, str],
    file: SettingsFile,
    connection: ExtensivConnection,
    days: tuple[date, date],
) -> DltSource:
    """Every table: orders and receivers modified on the facility's days
    ``[first, last]``, stock in full. Settings fail before any request."""
    token = sign_in(env, file)
    zone = ZoneInfo(connection.time_zone)
    first, last = days
    low = f"{first.isoformat()}T00:00:00"
    high = f"{(last + timedelta(days=1)).isoformat()}T00:00:00"
    scope = (
        f"readOnly.customerIdentifier.id=={connection.customer_id};"
        f"readOnly.facilityIdentifier.id=={connection.facility_id}"
    )
    sole = visible_customers(token) == {int(connection.customer_id)}
    resources: list[str | EndpointResource | DltResource] = []
    for spec in SPECS:
        params: dict[str, object] = {"pgsiz": PAGE_SIZE}
        if spec is STOCK:
            params["rql"] = f"facilityId=={connection.facility_id}"
        else:
            params["rql"] = f"{scope};{MODIFIED}=ge={low};{MODIFIED}=lt={high}"
            params["sort"] = SORT[spec.name]
            params.update(DETAIL[spec.name])
        # A fresh paginator each read: it keeps the page it is on.
        paged = replace(spec, paginator=ExtensivPaginator(PAGE_SIZE))
        resources.append(resource(paged, params, _shape(spec, connection, zone, sole)))
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": {"type": "bearer", "token": token},
            "headers": {"Accept": HAL},
            "session": session().session,
        },
        "resources": resources,
    }
    return rest_api_source(config, name=SOURCE)


class ExtensivPaginator(BasePaginator):
    """Pages by ``pgnum`` from 1 and stops after page
    ``ceil(totalResults / size)``, never asking past the end."""

    def __init__(self, size: int) -> None:
        super().__init__()
        self.size = size
        self.page = 1

    def init_request(self, request: Request) -> None:
        self.page = 1
        self._ask(request)

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        del data
        body = json_object(cast(object, response.json()))
        total = None if body is None else body.get("totalResults")
        if type(total) is not int:
            raise ValueError(
                f"Extensiv {response.request.path_url} answered without totalResults"
            )
        self._has_next_page = self.page < math.ceil(total / self.size)
        self.page += 1

    def update_request(self, request: Request) -> None:
        self._ask(request)

    def _ask(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str], request.params or {})
        params["pgnum"] = str(self.page)
        request.params = params


def utc(value: object, zone: ZoneInfo) -> datetime | None:
    """A facility-local time as Extensiv writes it, in UTC. A time with an
    offset keeps it; a repeated fall-back hour reads as its first."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"Extensiv sent a time that is not text: {value!r}")
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)
    return moment.astimezone(UTC)


def _localized(row: Row, fields: Fields, zone: ZoneInfo) -> Row:
    for name, (kind, _) in fields.items():
        if kind == "timestamp":
            row[name] = utc(row[name], zone)
    return row


def _shape(
    spec: TableSpec, connection: ExtensivConnection, zone: ZoneInfo, sole: bool
) -> Callable[[object], Row]:
    """A dlt map step: one record's declared columns, in the connection's
    scope, with times in UTC."""
    customer = int(connection.customer_id)
    facility = int(connection.facility_id)

    def shape(item: object) -> Row:
        row = spec.row(item)
        if spec is STOCK:
            if not sole:
                raise ValueError(
                    "Extensiv stock names no customer, and this account's user "
                    f"sees customers other than {customer}; stock is not read"
                )
            if row["facility_id"] != facility:
                raise ValueError(f"Extensiv stock is outside facility {facility}")
        elif row[CUSTOMER] != customer or row[FACILITY] != facility:
            raise ValueError(
                f"Extensiv {spec.path} returned a record outside customer "
                f"{customer} and facility {facility}"
            )
        _localized(row, spec.fields, zone)
        for child, fields in spec.nested.items():
            for line in cast(list[Row], row[child]):
                _localized(line, fields, zone)
        return row

    return shape
