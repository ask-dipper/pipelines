"""Impact Radius actions for one window of action dates (ADR 0058).

``windowed()`` is the source's public interface: its manifest, ``TABLES``,
and ``kit.windowed.load``. It imports no orchestrator.

``read`` is the whole source: dlt's REST client on the Impact v14
``Actions`` list of one advertiser account and program (Impact requires the
program), read twice a window: the actions whose action date,
``EventDate``, falls in ``[start, end)``, then those whose ``LockingDate``
does. Impact never deletes an action; it reverses or changes it until its
locking date, so the second read lands every action at its final state,
reversals included, without rereading old windows. dlt numbers pages from
one up to ``@numpages``, retries, and merges rows on the action ``Id``, so
an action read again lands once, at its latest state. Impact's date bounds
are inclusive; merge makes the shared instant harmless.
Only the fields below are kept; others (customer contact details and network
data) are dropped before normalization. All values stay source text.

``impact_radius.json`` holds the account SID, auth token and program.
"""

from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from urllib.parse import quote

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import HttpBasicAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import text_columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import IMPACT_RADIUS

SOURCE = "impact_radius"
DATASET = "raw_impact_radius"
ACTIONS_TABLE = "actions"
API = "https://api.impact.com/Advertisers/"
API_VERSION = "14"
# Impact's default and largest documented page.
PAGE_SIZE = 20000
# The dates a window reads actions by: when they happened, and when they
# locked, after which Impact changes them no more.
FILTERS = ("ActionDate", "LockingDate")
FIELDS: dict[str, str] = {
    "Id": "Impact action identity; merge key.",
    "CampaignId": "Impact program (campaign) identity.",
    "CampaignName": "Program name at extraction.",
    "AdId": "Ad identity credited with the action.",
    "MediaPartnerId": "Media partner identity credited with the action.",
    "MediaPartnerName": "Media partner name at extraction.",
    "ActionTrackerId": "Event type (action tracker) identity.",
    "ActionTrackerName": "Event type name at extraction.",
    "EventDate": "Action date: source event time text with its UTC offset.",
    "LockingDate": "Time after which the action can no longer be modified.",
    "Currency": "Currency of the amount and payout fields.",
    "ClientCost": "Total cost to the advertiser, as source text.",
    "Amount": "Sale amount, as source text.",
    "Payout": "Partner payout, as source text.",
    "DeltaAmount": "Change to the sale amount after modification, as source text.",
    "DeltaPayout": "Change to the payout after modification, as source text.",
    "Oid": "Advertiser order identity sent with the conversion.",
    "State": "Action state, such as PENDING, APPROVED or REVERSED.",
    "PromoCode": "Promotion code sent with the conversion.",
    "ReferringDomain": "Referring domain recorded by Impact.",
    "ReferringType": "Referral type recorded by Impact.",
    "CustomerStatus": "New or returning customer, as sent by the advertiser.",
    "CustomerCountry": "Customer country recorded by Impact.",
    "CustomerRegion": "Customer region recorded by Impact.",
}
COLUMNS = text_columns(FIELDS, ("Id",))
# The manifest: what this source can load, for any orchestrator. Names are
# the loaded table's, which dlt writes in snake case.
TABLES = (
    Table(
        ACTIONS_TABLE,
        ("id",),
        window_field="event_date",
        description="Impact actions by action date, each at its latest state.",
    ),
)


def windowed() -> WindowedSource:
    """Impact Radius behind the ``kit.windowed`` interface."""
    return WindowedSource(SOURCE, TABLES, pipeline, read)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The program's pipeline; its state belongs to the program and destination."""
    campaign = text_value(IMPACT_RADIUS.read(env), "campaign_id")
    return target(env, SOURCE).source_pipeline(DATASET, scope=campaign)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every action whose action date, or locking date, falls in
    ``[start, end)``. Settings fail before any request."""
    settings = IMPACT_RADIUS.read(env)
    sid = text_value(settings, "account_sid")
    client = RESTClient(
        base_url=f"{API}{quote(sid, safe='')}/",
        auth=HttpBasicAuth(sid, text_value(settings, "auth_token")),
        headers={"Accept": "application/json", "IR-Version": API_VERSION},
    )
    return impact_radius(client, text_value(settings, "campaign_id"), start, end)


@dlt.source(name=SOURCE)
def impact_radius(
    client: RESTClient, campaign: str, start: datetime, end: datetime
) -> DltResource:
    def actions() -> Iterator[list[dict[str, object]]]:
        for date in FILTERS:
            params = {
                "CampaignId": campaign,
                f"{date}Start": _instant(start),
                f"{date}End": _instant(end),
                "PageSize": PAGE_SIZE,
            }
            for page in client.paginate(
                "Actions",
                params=params,
                paginator=PageNumberPaginator(
                    base_page=1, page_param="Page", total_path="['@numpages']"
                ),
                data_selector="Actions",
            ):
                yield [keep(row) for row in list[object](page)]

    return dlt.resource(
        actions,
        name=ACTIONS_TABLE,
        primary_key="Id",
        write_disposition="merge",
        columns=COLUMNS,
    )


def keep(row: object) -> dict[str, object]:
    action = json_object(row)
    if action is None:
        raise ValueError("Impact returned an action that is not an object")
    return {name: action.get(name) for name in FIELDS}


def _instant(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset; Impact rejects fractional seconds."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+00:00")
