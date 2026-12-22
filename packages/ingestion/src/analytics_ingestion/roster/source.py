"""Roster for one window of update or creation times (ADR 0058).

``ROSTER`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

Attributions and referral rewards are read by ``updatedAt``, clicks
by ``createdAt`` and the events that record a deleted attribution or reward
by ``createdAt``, each with Roster's ``<field>Min`` and ``<field>Max`` set to
the window. Contacts have no time to filter by, so each read replaces the
snapshot. The reward reader verifies distinct IDs against Roster's counts
before dlt loads the result. Roster uses inclusive bounds. A row stamped
exactly at the end of a window can appear in both reads. The merge keeps
one copy by Roster ID.

Every row carries ``_synced_at``, when the read that last returned it began.
"""

from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import dlt
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    PageNumberPaginator,
)
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.rest import Row, resource
from analytics_ingestion.kit.schema import DECLARED_ONLY
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.roster.rewards import iso, reward_records
from analytics_ingestion.roster.source_declaration import SETTINGS
from analytics_ingestion.roster.tables import LISTINGS, REFERRAL_REWARDS, Listing, row

SOURCE = "roster"
BASE_URL = "https://api.getroster.com"
# Roster's gateway answers 504 at 120 seconds, so waiting longer cannot help.
REQUEST_TIMEOUT_SECONDS = 125
# Allow one more attempt on a slow page. The next successful pull still
# has to cover the entire open window.
REQUEST_ATTEMPTS = 2


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, contacts in full.
    Settings fail before any request."""
    token = text_value(SETTINGS.read(env), "api_token")
    synced_at = datetime.now(UTC)
    session = Client(
        request_timeout=REQUEST_TIMEOUT_SECONDS,
        request_max_attempts=REQUEST_ATTEMPTS,
        raise_for_status=False,
    ).session
    rewards = REFERRAL_REWARDS.spec

    def fetch(params: dict[str, str | int]) -> object:
        response = session.get(
            BASE_URL + rewards.path,
            params=params,
            headers={"Authorization": f"Bearer {token}"},
            allow_redirects=False,
        )
        if response.status_code == 504:
            raise TimeoutError("Roster rewards timed out")
        if response.status_code != 200:
            raise ValueError(f"Roster rewards returned HTTP {response.status_code}")
        return cast(object, response.json())

    @dlt.resource(
        name=rewards.name,
        primary_key=list(rewards.key),
        columns=rewards.columns(),
        schema_contract=DECLARED_ONLY,
        write_disposition="merge",
    )
    def referral_rewards() -> Iterator[Row]:
        try:
            for item in reward_records(fetch, start, end, REFERRAL_REWARDS.page_size):
                yield row(rewards, item, synced_at)
        except TimeoutError:
            # Roster can spend a second per reward. Nothing is emitted until
            # reconciliation, so a smaller pass never mixes two result sets.
            for item in reward_records(fetch, start, end, 10):
                yield row(rewards, item, synced_at)

    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": {"type": "bearer", "token": token},
            "session": session,
        },
        "resources": [
            referral_rewards
            if listing is REFERRAL_REWARDS
            else _resource(listing, start, end, synced_at)
            for listing in LISTINGS.values()
        ],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def _resource(
    listing: Listing, start: datetime, end: datetime, synced_at: datetime
) -> EndpointResource:
    spec = listing.spec
    params: dict[str, object] = {"pageSize": listing.page_size, **dict(listing.params)}
    if spec.window is not None:
        params[f"{_filter(spec.window)}Min"] = iso(start)
        params[f"{_filter(spec.window)}Max"] = iso(end)
    # A dlt map step takes one argument, since dlt passes ``meta`` to two.
    paged = replace(spec, paginator=paginator(listing))
    return resource(paged, params, lambda item: row(spec, item, synced_at))


def _filter(window: str) -> str:
    """The window column as Roster names the time it filters by:
    ``updated_at`` is ``updatedAt``."""
    first, *rest = window.split("_")
    return first + "".join(part.capitalize() for part in rest)


def paginator(listing: Listing) -> BasePaginator:
    spec = listing.spec
    if listing.walks_back and spec.window is not None:
        return WalkBack(spec.name, _filter(spec.window), listing.page_size)
    return PageNumberPaginator(
        base_page=1, page_param="pageIndex", total_path=listing.total_path
    )


class WalkBack(BasePaginator):
    """Pages a list Roster answers newest first, a page at most, whatever the
    page index: each request ends where the last one's oldest row is. Both
    bounds are inclusive, so that row is read again and merge keeps one. A
    full page all at one millisecond cannot be paged past, and a row without
    its time cannot be placed, so each fails the read in place of leaving the
    rest of the window unread."""

    def __init__(self, table: str, field: str, page_size: int) -> None:
        super().__init__()
        self.table = table
        self.field = field
        self.page_size = page_size
        self.before: str | None = None

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        del response  # Roster's answer says nothing more than its rows.
        times: list[str] = []
        for found in map(json_object, data or []):
            at = None if found is None else found.get(self.field)
            if not isinstance(at, str):
                # Counted as a short page, it would end the read early.
                raise ValueError(
                    f"Roster {self.table} returned a row without {self.field}, "
                    "the time the feed is paged by"
                )
            times.append(at)
        oldest = min(times, default=None)
        if len(times) < self.page_size or oldest is None:
            self._has_next_page = False
        elif oldest == self.before:
            raise ValueError(
                f"Roster {self.table} holds more rows at {oldest} than a page "
                f"of {self.page_size}, and the feed cannot page inside one time"
            )
        self.before = oldest

    def update_request(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str | None], request.params or {})
        params[f"{self.field}Max"] = self.before
        request.params = params


ROSTER = windowed.WindowedSource(
    SOURCE,
    tuple(listing.spec.manifest for listing in LISTINGS.values()),
    read,
)
