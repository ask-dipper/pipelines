"""Impact Radius actions for one window of action dates (ADR 0058).

``windowed()`` is the source's public interface: its manifest, ``TABLES``,
and ``kit.windowed.load``. It imports no orchestrator.

``read`` is the whole source: a dlt ``rest_api`` config for the Impact v14
``Actions`` list of one advertiser account and program (Impact requires the
program), filtered on the action date, ``EventDate``, in ``[start, end)``.
dlt numbers pages from one up to ``@numpages``, retries, and merges rows on
the action ``Id``, so an action read again lands once, at its latest state.
Impact's date bounds are inclusive; merge makes the shared instant harmless.
Only the fields below are kept; others (customer contact details and network
data) are dropped before normalization. All values stay source text.

``impact_radius.json`` holds the account SID, auth token and program.
"""

from collections.abc import Mapping
from datetime import UTC, datetime
from urllib.parse import quote

from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import HttpBasicAuth
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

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
    """Every action whose action date falls in ``[start, end)``."""
    settings = IMPACT_RADIUS.read(env)
    sid = text_value(settings, "account_sid")
    config: RESTAPIConfig = {
        "client": {
            "base_url": f"{API}{quote(sid, safe='')}/",
            "auth": HttpBasicAuth(sid, text_value(settings, "auth_token")),
            "headers": {"Accept": "application/json", "IR-Version": API_VERSION},
            "paginator": PageNumberPaginator(
                base_page=1, page_param="Page", total_path="['@numpages']"
            ),
        },
        "resources": [
            {
                "name": ACTIONS_TABLE,
                "primary_key": "Id",
                "write_disposition": "merge",
                "columns": COLUMNS,
                "processing_steps": [{"map": keep}],
                "endpoint": {
                    "path": "Actions",
                    "data_selector": "Actions",
                    "params": {
                        "CampaignId": text_value(settings, "campaign_id"),
                        "ActionDateStart": _instant(start),
                        "ActionDateEnd": _instant(end),
                        "PageSize": PAGE_SIZE,
                    },
                },
            }
        ],
    }
    source = rest_api_source(config, name=SOURCE)
    _ = source.resources[ACTIONS_TABLE].apply_hints(
        additional_table_hints={"description": TABLES[0].description}
    )
    return source


def keep(row: dict[str, object]) -> dict[str, object]:
    return {name: row.get(name) for name in FIELDS}


def _instant(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset; Impact rejects fractional seconds."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+00:00")
