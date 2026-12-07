"""The raw Roster tables: their endpoints, columns and row shape.

Each table keeps only the columns declared here, so a field Roster adds is
ignored until it is declared. A column is named as dlt names a nested field:
snake case, with ``__`` between an object and its field, so
``order.externalOrderId`` is ``order__external_order_id``.

Keys are whole numbers. Every other value stays text in JSON's spelling
(``19.99``, ``true``), so no number or time is reinterpreted at load;
staging gives each its type. A list or object in a text column is kept as
JSON text.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from dlt.common.data_types import TDataType

from analytics_ingestion.kit.parse import json_object, json_text
from analytics_ingestion.kit.rest import Row, TableSpec
from analytics_ingestion.kit.schema import Fields

SYNCED_AT = "_synced_at"
_SYNCED: tuple[TDataType, str] = (
    "timestamp",
    "When the last read that returned this row from Roster began.",
)


@dataclass(frozen=True)
class Listing:
    """One Roster list: the table it loads and how Roster pages it."""

    spec: TableSpec
    page_size: int
    # Where a response holds its page count; without it, read to an empty page.
    total_path: str | None = None
    # Query parameters every read sends, beyond the page and the window.
    params: tuple[tuple[str, str], ...] = ()
    # Roster ignores the page index, so each request ends at the oldest
    # window time the last one returned (``source.WalkBack``).
    walks_back: bool = False


def row(spec: TableSpec, item: object, synced_at: datetime) -> Row:
    """The declared columns of one Roster record, read at ``synced_at``;
    every text column keeps JSON's spelling."""
    record = json_object(item)
    found = spec.row(None if record is None else {**record, SYNCED_AT: synced_at})
    return {
        name: json_text(found[name]) if kind == "text" else found[name]
        for name, (kind, _) in spec.fields.items()
    }


def _ambassador(of: str) -> Fields:
    return {
        "ambassador__contact_id": ("text", f"Contact id of the ambassador {of}."),
        "ambassador__email_address": ("text", "The ambassador's email address."),
        "ambassador__first_name": ("text", "The ambassador's first name."),
        "ambassador__last_name": ("text", "The ambassador's last name."),
    }


_CREATED: Fields = {"created_at": ("text", "When Roster created the row, as UTC text.")}
_UPDATED: Fields = {
    "updated_at": (
        "text",
        (
            "When Roster last updated the row, as UTC text. Roster changes "
            "some fields without moving it."
        ),
    )
}

ATTRIBUTIONS = Listing(
    TableSpec(
        name="attributions",
        path="/v2/attributions",
        key=("attribution_id",),
        selector="result.data[*].attributions[*]",
        description=(
            "Orders Roster credits to an ambassador, by update time, merged on "
            "attribution_id. An attribution Roster deletes stays."
        ),
        window="updated_at",
        fields={
            "attribution_id": ("bigint", "Roster attribution identity; merge key."),
            "attribution_method": (
                "text",
                (
                    "How the order was matched: discountCode, referralLink, "
                    "emailAddress or rewardCode."
                ),
            ),
            "attribution_source": ("text", "The discount code or referral link used."),
            "attribution_status": ("text", "Attribution status, such as active."),
            "attribution_type": ("text", "Attribution type: referral or personal."),
            **_ambassador("credited with the order"),
            "order__order_id": ("text", "Roster's identity of the order."),
            "order__external_order_id": (
                "text",
                "The store's order id, such as Shopify's.",
            ),
            "order__external_order_number": ("text", "The store's order number."),
            "order__external_order_source": ("text", "The store the order came from."),
            "order__order_date": ("text", "When the order was placed, as source text."),
            "order__subtotal_price": (
                "text",
                "Order subtotal before tax and shipping.",
            ),
            "order__total_price": ("text", "Order total with tax and shipping."),
            "order__currency": ("text", "Currency of the order's prices."),
            "order__financial_status": ("text", "Payment status of the order."),
            "order__fulfillment_status": ("text", "Fulfillment status of the order."),
            "order__status": ("text", "Order status, such as created or fulfilled."),
            "order__cancelled_at": (
                "text",
                "When the order was cancelled; null if not.",
            ),
            "order__discount_codes": (
                "json",
                "Discount codes used on the order, a list.",
            ),
            "order__referral_link_id": (
                "text",
                "Referral link the order came through.",
            ),
            "new_customer": ("text", "Whether the order came from a new customer."),
            **_CREATED,
            **_UPDATED,
            SYNCED_AT: _SYNCED,
        },
        required=(SYNCED_AT,),
    ),
    # Roster rejects page sizes above 250 everywhere except attributions.
    page_size=5000,
    total_path="result.pagination.totalPages",
)
REFERRAL_REWARDS = Listing(
    TableSpec(
        name="referral_rewards",
        path="/v2/referral-rewards",
        key=("referral_reward_id",),
        selector="result.data",
        description=(
            "Commission or points an ambassador earned for a referral, by update "
            "time, merged on referral_reward_id. A reward Roster deletes stays."
        ),
        window="updated_at",
        fields={
            "referral_reward_id": ("bigint", "Roster reward identity; merge key."),
            "attribution_id": ("text", "Attribution the reward is for; null for some."),
            **_ambassador("who earned the reward"),
            "reward_type": ("text", "Kind of reward: commission or points."),
            "reward_value": ("text", "Reward earned, in currency units or points."),
            "status": ("text", "Reward status: pending, approved, rejected or paid."),
            "internal_note": ("text", "Free-text note the program's staff wrote."),
            "order_details__order_id": ("text", "Roster's identity of the order."),
            "order_details__external_order_id": ("text", "The store's order id."),
            "order_details__external_order_number": (
                "text",
                "The store's order number.",
            ),
            "order_details__order_date": ("text", "When the order was placed."),
            "order_details__order_subtotal": (
                "text",
                "Order subtotal the reward used.",
            ),
            "reward_settings__reward_setting_id": ("text", "Reward rule that applied."),
            "reward_settings__program_id": (
                "text",
                "Program the reward rule belongs to.",
            ),
            "reward_settings__type": (
                "text",
                "How the rule pays: percentage or fixed.",
            ),
            "reward_settings__amount": (
                "text",
                "The rule's percentage or fixed amount.",
            ),
            "reward_settings__approval_method": ("text", "Approval: Manual or Auto."),
            "reward_settings__recurrence": (
                "text",
                "Whether the rule pays repeatedly.",
            ),
            "reward_settings__start_date": ("text", "When the rule starts to apply."),
            "reward_settings__end_date": ("text", "When the rule ends; null if open."),
            **_CREATED,
            **_UPDATED,
            SYNCED_AT: _SYNCED,
        },
        required=(SYNCED_AT,),
    ),
    # Roster can take a second or more per reward row it returns, and a page
    # that needs over 120 seconds times out (seen 2026-11-17). Ten rows a page
    # stays well inside that.
    page_size=10,
    total_path="result.pagination.totalPages",
)
CLICKS = Listing(
    TableSpec(
        name="clicks",
        path="/v2/clicks",
        key=("click_id",),
        selector="result",
        description=(
            "Clicks on ambassador referral links, by click time, merged on click_id."
        ),
        window="created_at",
        fields={
            "click_id": ("bigint", "Roster click identity; merge key."),
            **_ambassador("whose link was clicked"),
            "referral_link_id": ("text", "Referral link that was clicked."),
            "landing_page_url": ("text", "Page the click arrived at."),
            "referrer_url": ("text", "Page the click came from."),
            "user_agent": ("text", "Browser user agent of the visitor."),
            "query_params": ("text", "Query parameters of the clicked URL."),
            "utm_params": ("text", "UTM parameters of the clicked URL."),
            "created_at": ("text", "When the click happened, as UTC text."),
            SYNCED_AT: _SYNCED,
        },
        required=(SYNCED_AT,),
    ),
    page_size=250,
)
CONTACTS = Listing(
    TableSpec(
        name="contacts",
        path="/v2/contacts",
        key=("contact_id",),
        selector="result",
        description=(
            "Every ambassador profile Roster holds, replaced in full by each read."
        ),
        fields={
            "contact_id": ("bigint", "Roster contact identity; merge key."),
            "first_name": ("text", "The contact's first name."),
            "last_name": ("text", "The contact's last name."),
            "email_address": ("text", "The contact's email address."),
            "phone_number": ("text", "The contact's phone number."),
            "program__program_id": ("text", "Program the contact belongs to."),
            "program__program_key": ("text", "The program's key."),
            "program__program_name": ("text", "The program's name."),
            "program__date_added": ("text", "When the contact joined the program."),
            "referral_link": ("text", "The contact's referral link URL."),
            "referral_link_ids": ("text", "Ids of the contact's referral links."),
            "sharable_codes": ("text", "Discount codes the contact can share."),
            "magic_code": ("text", "Code the contact signs in to the portal with."),
            "instagram_handles": ("text", "The contact's Instagram handles."),
            "tiktok_handles": ("text", "The contact's TikTok handles."),
            "facebook_handles": ("text", "The contact's Facebook handles."),
            "twitter_handles": ("text", "The contact's Twitter handles."),
            "shipping_address__city": ("text", "Shipping city."),
            "shipping_address__province": ("text", "Shipping state or province."),
            "shipping_address__country": ("text", "Shipping country."),
            "shipping_address__postal_code": ("text", "Shipping postal code."),
            "shipping_address__street": ("text", "Shipping street address."),
            "shipping_address__street2": ("text", "Second line of the street address."),
            "contact_owner_email": ("text", "Email of the staff member who owns it."),
            "tags": ("text", "Tags the program gave the contact."),
            "date_of_birth": ("text", "The contact's date of birth."),
            "life_time_points": ("text", "Points the contact has earned in total."),
            "last_accessed_portal_date": (
                "text",
                "When the contact last used the portal.",
            ),
            "terms_agreement_date": ("text", "When the contact agreed to the terms."),
            "date_added": ("text", "When the contact was added to Roster."),
            SYNCED_AT: _SYNCED,
        },
        required=(SYNCED_AT,),
    ),
    page_size=250,
)
# Roster keeps no deleted row, but its events feed records each delete of an
# attribution or a referral reward. The feed starts in 2024.
DELETE_EVENTS = Listing(
    TableSpec(
        # Not ``deletions``: before the move to windows, a reread kept confirmed
        # deletions under that name in another shape, which no column can join.
        name="delete_events",
        path="/v2/events",
        key=("event_id",),
        selector="result.data",
        description=(
            "Attributions and referral rewards Roster deleted, one row per delete "
            "event, by delete time, merged on event_id. Roster's feed starts in "
            "2024, so earlier deletes are not here."
        ),
        window="created_at",
        fields={
            "event_id": ("bigint", "Roster event identity; merge key."),
            "subject_type": (
                "text",
                "What was deleted: attribution or referralReward.",
            ),
            "subject_id": (
                "bigint",
                "The deleted row's attribution_id or referral_reward_id.",
            ),
            "message": ("text", "Roster's description of the event."),
            "created_at": ("text", "When Roster deleted the row, as UTC text."),
            SYNCED_AT: _SYNCED,
        },
        required=(SYNCED_AT,),
    ),
    # Roster answers at most 50 events a request, whatever size is asked for.
    page_size=50,
    params=(("verb", "deleted"),),
    walks_back=True,
)
LISTINGS: Mapping[str, Listing] = {
    listing.spec.name: listing
    for listing in (ATTRIBUTIONS, REFERRAL_REWARDS, CLICKS, CONTACTS, DELETE_EVENTS)
}
