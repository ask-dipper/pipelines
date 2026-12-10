"""Extensiv orders, receipts and stock for one window (ADR 0058).

``source(name, settings)`` is the source's public interface for one
client.yaml connection, ``extensiv.<name>`` (ADR 0067): one warehouse
account, read with the REST API client in ``extensiv_<name>.json`` and
loaded into ``raw_extensiv_<name>``. Its manifest is ``TABLES``; callers use
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` signs in (``POST AuthServer/api/Token``, client credentials for
the account's user; ``ExtensivAuth`` signs in again before the hour-long
token expires) and is then a dlt ``rest_api`` config for Extensiv's lists:

* Orders and receivers by last-modified time, with their lines (and an
  order's packages) as nested tables, merged on their IDs. Extensiv filters
  by whole days of the facility's clock, so a window asks for every
  facility day it touches, ``[first day 00:00, last day + 1 00:00)``
  (``kit.windowed.read_days``). Reading a window twice is harmless.
* Stock is a snapshot of each item's quantities, read in full and replaced.
  Extensiv cannot filter it by customer, and its rows name none, so it is
  read only when the account's user sees this one customer.

Every request names the connection's customer and facility, and a record of
any other fails the read before anything loads. Orders and receivers page
past the last ID read, so a record changed mid-read shifts no other
(``ExtensivPaginator``); stock pages by ``pgnum``, and stock on more than
one page is read twice and must agree (``stock``).
A page short of ``totalResults``, or a key sent twice, fails the read.
JSON numbers with a fraction are read as ``Decimal``, and each value is
parsed as its declared type before it loads.
Extensiv writes times in the facility's zone without an offset; each is
converted to UTC (an hour that a fall-back repeats reads as its first).
Only the columns ``tables`` declares load: names, streets and notes are
dropped before dlt sees them. dlt retries 429s and server errors; any other
error answer fails the read.
"""

import base64
import json
import math
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import cache, partial
from typing import cast
from zoneinfo import ZoneInfo

import dlt
from analytics_client_config import ExtensivConnection
from dlt.common.configuration import configspec
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import AuthConfigBase
from dlt.sources.helpers.rest_client.paginators import BasePaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import PreparedRequest, Request, Response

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
from analytics_ingestion.kit.schema import (
    DECIMAL_PRECISION,
    DECIMAL_SCALE,
    DECLARED_ONLY,
    Fields,
)
from analytics_ingestion.kit.settings_file import SettingsFile, text_value

SOURCE = "extensiv"
BASE_URL = "https://secure-wms.com/"
PAGE_SIZE = 500
REQUEST_TIMEOUT_SECONDS = 180
# A token lasts an hour; one is renewed this long before it expires.
DEFAULT_TOKEN_SECONDS = 3600
RENEW_EARLY_SECONDS = 300
HAL = "application/hal+json"
# The ID each list sorts by; each next page asks for IDs past the last one
# read. Extensiv refuses to sort stock, which fits on a page or two.
SORT = {"orders": "readOnly.orderId", "receivers": "readOnly.receiverId"}
# What a windowed list also asks for: its lines and, for orders, packages.
# Lines come with each record; no loaded column reads their saved
# elements. Receiver type 4 lists receipts and returns; Extensiv's default,
# 0, leaves returns out.
DETAIL = {
    "orders": {"detail": "All", "itemdetail": "None"},
    "receivers": {"detail": "All", "itemDetail": "None", "receiverType": 4},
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


def exact_numbers(response: Response) -> Response:
    """A dlt response action: the body's JSON numbers with a fraction read as
    ``Decimal``, not float, so amounts keep every digit. The body is decoded
    once, on first use, for both the records and the paginator."""
    decoded = cache(
        lambda: cast(object, json.loads(response.text, parse_float=Decimal))
    )
    vars(response)["json"] = lambda **_kwargs: decoded()
    return response


@configspec
class ExtensivAuth(AuthConfigBase):
    """Adds the account user's bearer token, signing in again
    ``RENEW_EARLY_SECONDS`` before it expires: Extensiv's lasts an hour.
    A dlt auth config, so the ``rest_api`` client and plain requests share
    it. Errors never repeat a secret."""

    def __init__(self, env: Mapping[str, str], file: SettingsFile) -> None:
        super().__init__()
        settings = file.read(env)
        basic = base64.b64encode(
            f"{text_value(settings, 'client_id')}:"
            f"{text_value(settings, 'client_secret')}".encode()
        ).decode()
        # Not configuration fields: dlt resolves nothing about them.
        self._basic = basic
        self._user = text_value(settings, "user_login_id")
        self._token = ""
        self._renew_at = 0.0

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        request.headers["Authorization"] = f"Bearer {self.token()}"
        return request

    def token(self) -> str:
        if time.monotonic() >= self._renew_at:
            self._sign_in()
        return self._token

    def _sign_in(self) -> None:
        response = session().session.post(
            BASE_URL + "AuthServer/api/Token",
            headers={
                "Authorization": f"Basic {self._basic}",
                "Accept": "application/json",
            },
            json={"grant_type": "client_credentials", "user_login_id": self._user},
        )
        if not response.ok:
            raise ValueError(f"Extensiv sign-in failed: HTTP {response.status_code}")
        body = json_object(cast(object, response.json())) or {}
        token, lasts = body.get("access_token"), body.get("expires_in")
        if not isinstance(token, str) or not token:
            raise ValueError("Extensiv sign-in failed: no token returned")
        seconds = lasts if type(lasts) is int else DEFAULT_TOKEN_SECONDS
        self._token = token
        self._renew_at = time.monotonic() + seconds - RENEW_EARLY_SECONDS


def require_sole_customer(auth: ExtensivAuth, customer: int) -> None:
    """Stock rows name no customer, so stock is read only when the account's
    user sees ``customer`` and no other. Runs before stock is asked for."""
    response = session().session.get(
        BASE_URL + "customers",
        headers={"Accept": HAL},
        params={"pgsiz": 2, "pgnum": 1},
        auth=auth,
    )
    if not response.ok:
        raise ValueError(f"Extensiv customers failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json())) or {}
    embedded = json_object(body.get("_embedded")) or {}
    found = embedded.get(CUSTOMER_REL)
    records = cast(list[object], found) if isinstance(found, list) else []
    seen = [
        _id_or_none(
            (json_object((json_object(record) or {}).get("readOnly")) or {}).get(
                "customerId"
            )
        )
        for record in records
    ]
    if body.get("totalResults") != 1 or seen != [customer]:
        raise ValueError(
            "Extensiv stock names no customer, and this account's user does not "
            f"see customer {customer} alone; stock is not read"
        )


def read(
    env: Mapping[str, str],
    file: SettingsFile,
    connection: ExtensivConnection,
    days: tuple[date, date],
) -> DltSource:
    """Every table: orders and receivers modified on the facility's days
    ``[first, last]``, stock in full. Settings fail before any request."""
    auth = ExtensivAuth(env, file)
    _ = auth.token()  # A refused sign-in fails before any list is asked.
    zone = ZoneInfo(connection.time_zone)
    first, last = days
    low = f"{first.isoformat()}T00:00:00"
    high = f"{(last + timedelta(days=1)).isoformat()}T00:00:00"
    scope = (
        f"readOnly.customerIdentifier.id=={connection.customer_id};"
        f"readOnly.facilityIdentifier.id=={connection.facility_id}"
    )
    resources: list[str | EndpointResource | DltResource] = []
    for spec in SPECS:
        shape = _shape(spec, connection, zone)
        if spec is STOCK:
            resources.append(stock(auth, connection, shape))
            continue
        params: dict[str, object] = {
            "pgsiz": PAGE_SIZE,
            "pgnum": 1,
            "rql": f"{scope};{MODIFIED}=ge={low};{MODIFIED}=lt={high}",
            "sort": SORT[spec.name],
            **DETAIL[spec.name],
        }
        # A fresh paginator each read: it keeps the last ID read.
        paginator = ExtensivPaginator(PAGE_SIZE, spec.path, SORT[spec.name])
        paged = replace(spec, paginator=paginator)
        resources.append(resource(paged, params, shape))
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": auth,
            "headers": {"Accept": HAL},
            "session": session().session,
        },
        "resource_defaults": {"endpoint": {"response_actions": [exact_numbers]}},
        "resources": resources,
    }
    return rest_api_source(config, name=SOURCE)


class ExtensivPaginator(BasePaginator):
    """Pages a list sorted by an ID (``after``, such as ``readOnly.orderId``)
    ``size`` records at a time, asking each next page for IDs past the last
    one read, so a record that leaves or joins the list mid-read moves no
    other across pages. It stops on a page that holds every record left, so
    it never asks past the end. A page short of what ``totalResults``
    promises fails, so an incomplete answer never loads as complete, and so
    does an ID not past the one before it, which paging past would skip."""

    def __init__(self, size: int, path: str, after: str) -> None:
        super().__init__()
        self.size = size
        self.path = path
        self.after = after
        self.last: int | None = None
        self.rql = ""

    def init_request(self, request: Request) -> None:
        self.last = None
        self.rql = str(self._params(request).get("rql", ""))

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        body = json_object(cast(object, response.json()))
        total = None if body is None else body.get("totalResults")
        if type(total) is not int:
            raise ValueError(f"Extensiv {self.path} answered without totalResults")
        records = data or []
        if len(records) != min(total, self.size):
            raise ValueError(
                f"Extensiv {self.path} said a page holds {min(total, self.size)} "
                f"records but sent {len(records)}"
            )
        for record in records:
            found: object = record
            for step in self.after.split("."):
                found = (json_object(found) or {}).get(step)
            key = _id_or_none(found)
            if key is None:
                raise ValueError(f"Extensiv {self.path} sent a record without its ID")
            if self.last is not None and key <= self.last:
                raise ValueError(
                    f"Extensiv {self.path} sent a page out of {self.after} order"
                )
            self.last = key
        self._has_next_page = total > self.size

    def update_request(self, request: Request) -> None:
        self._params(request)["rql"] = f"{self.rql};{self.after}=gt={self.last}"

    def _params(self, request: Request) -> dict[str, str]:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str], request.params or {})
        request.params = params
        return params


def stock(
    auth: ExtensivAuth, connection: ExtensivConnection, shape: Callable[[object], Row]
) -> DltResource:
    """Stock, a snapshot that replaces the last. Extensiv can't sort it, so
    it pages by number, and a record removed and another added mid-read
    would skip one while keeping the total. So stock on more than one page
    is read twice, and the read fails unless both passes hold the same
    items once each, in any order. Pages load as they arrive; a failed check fails the
    extract, so nothing is replaced. Stock rows name no customer, so stock
    is read only when the account's user sees this customer alone."""
    customer, facility = int(connection.customer_id), int(connection.facility_id)

    def records() -> Iterator[list[object]]:
        require_sole_customer(auth, customer)
        first: list[tuple[int | None, str]] = []
        pages = 0
        for page in _stock_pages(auth, facility):
            first += map(_stock_key, page)
            pages += 1
            yield page
        if pages > 1:
            again = [
                key
                for page in _stock_pages(auth, facility)
                for key in map(_stock_key, page)
            ]
            # A pass that repeats an item can hide one it missed.
            if len(set(again)) != len(again) or sorted(again) != sorted(first):
                raise ValueError(
                    "Extensiv stock changed while it was read: its pages shifted, "
                    "so an item may be missing"
                )

    return dlt.resource(
        records,
        name=STOCK.name,
        primary_key=list(STOCK.key),
        write_disposition="replace",
        columns=STOCK.columns(),
        schema_contract=DECLARED_ONLY,
    ).add_map(shape)


def _stock_pages(auth: ExtensivAuth, facility: int) -> Iterator[list[object]]:
    """Each page of the facility's stock, by ``pgnum``, up to the first
    page's ``totalResults`` and never past it. A page short of that total,
    or a total that changes between pages, fails."""
    page, total = 1, None
    while total is None or page <= math.ceil(total / PAGE_SIZE):
        response = session().session.get(
            BASE_URL + STOCK.path,
            headers={"Accept": HAL},
            params={
                "pgsiz": PAGE_SIZE,
                "pgnum": page,
                "rql": f"facilityId=={facility}",
            },
            auth=auth,
        )
        if not response.ok:
            raise ValueError(
                f"Extensiv {STOCK.path} failed: HTTP {response.status_code}"
            )
        body = json_object(cast(object, exact_numbers(response).json())) or {}
        found, listed = body.get("totalResults"), body.get(STOCK.selector, [])
        if type(found) is not int or not isinstance(listed, list):
            raise ValueError(f"Extensiv {STOCK.path} answered without its records")
        if total not in (None, found):
            raise ValueError(
                "Extensiv stock changed while it was read: its total went from "
                f"{total} to {found}"
            )
        total = found
        records = cast(list[object], listed)
        held = min(total - (page - 1) * PAGE_SIZE, PAGE_SIZE)
        if len(records) != held:
            raise ValueError(
                f"Extensiv {STOCK.path} said a page holds {held} records but sent "
                f"{len(records)}"
            )
        yield records
        page += 1


def _stock_key(record: object) -> tuple[int | None, str]:
    """A stock record's key as it loads: an ID sent as text matches the same
    number, and no qualifier matches ``''``."""
    row = json_object(record) or {}
    item = json_object(row.get("itemIdentifier")) or {}
    qualifier = row.get("qualifier")
    return _id_or_none(item.get("id")), "" if qualifier is None else str(qualifier)


def utc(value: object, zone: ZoneInfo) -> datetime | None:
    """A facility-local time as Extensiv writes it, in UTC. A time with an
    offset keeps it; a repeated fall-back hour reads as its first."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("is not text")
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("is not an ISO time") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)
    return moment.astimezone(UTC)


def _typed(row: Row, fields: Fields, zone: ZoneInfo, where: str) -> Row:
    """``row``'s values as their declared types, with times in UTC, so keys
    compare as they load. A value that does not fit fails the read, naming
    the field but never the value."""
    for name, (kind, _) in fields.items():
        try:
            row[name] = _parsed(row[name], kind, zone)
        except ValueError as error:
            raise ValueError(f"Extensiv {where} sent a {name} that {error}") from None
    return row


def _parsed(value: object, kind: str, zone: ZoneInfo) -> object:
    """``value`` as a ``kind`` column holds it. A list or object fails
    everywhere: dlt would load it as an undeclared table."""
    if value is None:
        return None
    if isinstance(value, dict | list):
        raise ValueError("is a list or object")
    if kind == "timestamp":
        return utc(value, zone)
    if kind == "bool":
        if not isinstance(value, bool):
            raise ValueError("is not true or false")
        return value
    if kind == "text":
        if isinstance(value, bool):
            raise ValueError("is not text")
        return str(value)
    if isinstance(value, bool):
        raise ValueError("is not a number")
    try:
        number = Decimal(cast(str | int | Decimal, value))
    except (InvalidOperation, TypeError):
        raise ValueError("is not a number") from None
    if kind == "bigint":
        return _whole(number)
    return _amount(number)


def _whole(number: Decimal) -> int:
    """``number`` if a ``bigint`` column holds it unchanged: DuckDB would
    refuse a larger one at load, leaving a package every later run retries."""
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError("is not a whole number")
    if not -(2**63) <= number < 2**63:
        raise ValueError("is out of range")
    return int(number)


def _id_or_none(value: object) -> int | None:
    """An ID, whether sent as a number or as text, or None if ``value`` is
    not one."""
    if value is None or isinstance(value, bool | dict | list):
        return None
    try:
        return _whole(Decimal(cast(str | int | Decimal, value)))
    except (InvalidOperation, TypeError, ValueError):
        return None


def _amount(number: Decimal) -> Decimal:
    """``number`` if ``decimal(DECIMAL_PRECISION, DECIMAL_SCALE)`` holds it
    unchanged."""
    _, digits, exponent = number.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError("is not a number")
    cut = -DECIMAL_SCALE - exponent
    if cut > 0 and any(digits[-cut:]):
        raise ValueError(f"has more than {DECIMAL_SCALE} decimal places")
    if len(digits) + exponent > DECIMAL_PRECISION - DECIMAL_SCALE:
        raise ValueError("is too large")
    return number


def _unqualified_as_empty(item: object) -> object:
    """Extensiv treats a null qualifier and an empty one alike; stock keys on
    it, so either reads as empty."""
    record = json_object(item)
    if record is None or record.get("qualifier") is not None:
        return item
    return {**record, "qualifier": ""}


def _shape(
    spec: TableSpec, connection: ExtensivConnection, zone: ZoneInfo
) -> Callable[[object], Row]:
    """A dlt map step: one record's declared columns as their types, in the
    connection's scope, with times in UTC. A stock item sent twice in a
    read, or a line or package sent twice in a record, fails the read rather
    than loading two rows with one key. Orders and receivers need no such
    set: ``ExtensivPaginator`` fails on any ID not past the one before."""
    customer = int(connection.customer_id)
    facility = int(connection.facility_id)
    seen: set[tuple[object, ...]] = set()

    def shape(item: object) -> Row:
        if spec is STOCK:
            item = _unqualified_as_empty(item)
        row = _typed(spec.row(item), spec.fields, zone, spec.name)
        if spec is STOCK:
            if row["facility_id"] != facility:
                raise ValueError(f"Extensiv stock is outside facility {facility}")
        elif row[CUSTOMER] != customer or row[FACILITY] != facility:
            raise ValueError(
                f"Extensiv {spec.path} returned a record outside customer "
                f"{customer} and facility {facility}"
            )
        if spec is STOCK:
            _once(seen, row, spec.key, spec.name)
        for child, fields in spec.nested.items():
            ids: set[tuple[object, ...]] = set()
            for line in cast(list[Row], row[child]):
                _ = _typed(line, fields, zone, f"{spec.name} {child}")
                key = spec.nested_required.get(child, ())
                _once(ids, line, key, f"{spec.name} {child}")
        return row

    return shape


def _once(
    seen: set[tuple[object, ...]], row: Row, key: tuple[str, ...], where: str
) -> None:
    """Adds ``row``'s ``key`` to ``seen``, failing if it is already there.
    The error names the key's columns, never its values."""
    if not key:
        return
    values = tuple(row[name] for name in key)
    if values in seen:
        raise ValueError(f"Extensiv {where} sent one {', '.join(key)} twice")
    seen.add(values)
