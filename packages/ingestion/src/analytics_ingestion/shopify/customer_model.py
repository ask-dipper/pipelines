"""Raw customer contract: table and column declarations.

Physical tables in the customer dataset (``SHOPIFY_CUSTOMERS_DATASET``):

======================================  =====================================
Table                                   Content
======================================  =====================================
``customers``                           One row per (shop_id, customer_id)
``customers__tax_exemptions``           Source tax-exemption codes
``customers__addresses``                Every ``addressesV2`` address
``customers__tags``                     Tags, original values
``customers__metafields``               Approved metafield values
``customers__company_contacts``         B2B contact/location links
``customer_summaries``                  One row per customer Shopify has now
``customer_field_access``               Access result per field group
======================================  =====================================

``customers`` is merged on its key: a load writes each customer updated in
its window as Shopify has it now, with its children. Every child row carries
``shop_id`` and ``customer_id``; consumers never need dlt's ``_dlt_*`` keys.

``customer_summaries`` and ``customer_field_access`` are snapshots, replaced
by each load. Shopify's order count, spend and statistics change without
``updated_at``, so the summaries list them for every customer; a customer
missing from it has been deleted in Shopify, and the load deletes it and its
children from ``customers``. Columns of a field group Shopify denied are
NULL; ``customer_field_access`` distinguishes that from a source NULL.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import (
    POSITION,
    SHOP_ID,
    Tables,
    boolean,
    decimal,
    integer,
    metafield_columns,
    nested,
    text,
    timestamp,
)
from analytics_ingestion.shopify.parse import metafield_excluded
from analytics_ingestion.shopify.pipeline import Column

ROOT_TABLE = "customers"
SUMMARIES_TABLE = "customer_summaries"
ACCESS_TABLE = "customer_field_access"

# Field groups whose access is checked on every load. ``profile`` is required.
FIELD_GROUPS = (
    "profile",
    "names",
    "email",
    "phone",
    "addresses",
    "summaries",
    "statistics",
    "tags",
    "metafields",
    "tax_id",
    "company_contacts",
    "external_identities",
)
EXCLUDED_GROUPS = frozenset({"external_identities"})


def _group(description: str, group: str) -> str:
    """Columns of an optional field group are null when it was not read."""
    return f"{description} Null unless the {group} field group was available."


def _consent(prefix: str, channel: str, group: str) -> list[Column]:
    return [
        text(f"{prefix}_state", _group(f"{channel} marketing consent state.", group)),
        text(
            f"{prefix}_opt_in_level",
            _group(f"{channel} opt-in level, such as SINGLE_OPT_IN.", group),
        ),
        text(
            f"{prefix}_collected_from",
            _group(f"Where {channel} consent was collected, such as SHOPIFY.", group),
        ),
        timestamp(
            f"{prefix}_updated_at",
            _group(f"UTC instant {channel} consent last changed.", group),
        ),
        text(
            f"{prefix}_source_location_id",
            _group(f"Shopify location that collected {channel} consent.", group),
        ),
    ]


CUSTOMER_ID = text("customer_id", "Shopify global ID of the customer.", False)

CUSTOMER_COLUMNS = [
    SHOP_ID,
    CUSTOMER_ID,
    text("legacy_id", "Numeric customer ID shown in Shopify admin URLs."),
    text("first_name", _group("First name. Restricted personal data.", "names")),
    text("last_name", _group("Last name. Restricted personal data.", "names")),
    text(
        "display_name", _group("Full display name. Restricted personal data.", "names")
    ),
    timestamp("created_at", "UTC instant Shopify created the customer.", False),
    timestamp("updated_at", "UTC instant Shopify last changed the customer.", False),
    text("locale", "Customer's preferred language, such as en or fr-CA."),
    text("account_state", "Customer account state, such as ENABLED or DISABLED."),
    boolean("is_email_verified", "Whether the customer verified their email address."),
    text(
        "product_subscriber_status",
        "Product subscription status, such as NEVER_SUBSCRIBED.",
    ),
    boolean(
        "is_data_sale_opted_out",
        "Whether the customer opted out of having their data sold or shared.",
    ),
    boolean("is_tax_exempt", "Whether the customer is exempt from all taxes."),
    text(
        "customer_note",
        _group("Staff note on the customer. Restricted personal data.", "names"),
    ),
    text(
        "default_address_id",
        "Shopify ID of the default address in customers__addresses.",
    ),
    text(
        "email_address",
        _group("Default email address. Restricted personal data.", "email"),
    ),
    boolean(
        "is_email_format_valid",
        _group("Whether the default email address is well formed.", "email"),
    ),
    text(
        "email_marketing_state",
        _group("Email marketing consent state, such as SUBSCRIBED.", "email"),
    ),
    text(
        "email_marketing_opt_in_level",
        _group("Email opt-in level, such as CONFIRMED_OPT_IN.", "email"),
    ),
    timestamp(
        "email_marketing_updated_at",
        _group("UTC instant email consent last changed.", "email"),
    ),
    text(
        "email_marketing_source_location_id",
        _group("Shopify location that collected email consent.", "email"),
    ),
    text(
        "email_open_tracking_level",
        _group("Whether email opens may be tracked, such as OPTED_IN.", "email"),
    ),
    text(
        "phone_number",
        _group("Default phone number. Restricted personal data.", "phone"),
    ),
    *_consent("sms_marketing", "SMS", "phone"),
    *_consent("whatsapp_marketing", "WhatsApp", "whatsapp_consent"),
    text("tax_id", _group("Customer tax registration ID.", "tax_id")),
]

_KEYS = [SHOP_ID, CUSTOMER_ID]


def _address(name: str, description: str) -> Column:
    return text(name, f"{description} Restricted personal data.")


# Child path under the customers root -> columns (physical ``customers__<path>``).
NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tax_exemptions",): [
        *_KEYS,
        POSITION,
        text("code", "Shopify tax exemption code.", False),
    ],
    ("addresses",): [
        *_KEYS,
        text("address_id", "Shopify ID of the mailing address.", False),
        boolean(
            "is_default_address",
            "Whether this is the customer's default address.",
            False,
        ),
        _address("first_name", "First name on the address."),
        _address("last_name", "Last name on the address."),
        _address("full_name", "Full name on the address."),
        text("company", "Company name on the address."),
        _address("phone_number", "Phone number on the address."),
        _address("address_line_1", "First street line."),
        _address("address_line_2", "Second street line."),
        text("postal_code", "Postal or ZIP code."),
        text("city", "City."),
        text("province_name", "Province or state name."),
        text("province_code", "Province or state code."),
        text("country_name", "Country name."),
        text("country_code", "ISO 3166-1 alpha-2 country code."),
        text("time_zone", "IANA time zone of the address."),
        decimal("latitude", "Latitude Shopify geocoded. Restricted personal data."),
        decimal("longitude", "Longitude Shopify geocoded. Restricted personal data."),
        boolean(
            "are_coordinates_validated", "Whether Shopify validated the coordinates."
        ),
        text(
            "address_validation_status",
            "Shopify address validation summary, such as NO_ISSUES.",
        ),
    ],
    ("tags",): [*_KEYS, POSITION, text("tag", "Customer tag as entered.", False)],
    ("metafields",): [*_KEYS, *metafield_columns("customer")],
    ("company_contacts",): [
        *_KEYS,
        text(
            "company_contact_id", "Shopify global ID of the B2B company contact.", False
        ),
        text("company_id", "Shopify global ID of the contact's company.", False),
        # Empty string when the contact has no role assignment, so the
        # composite grain (contact, location) never contains a NULL key.
        text(
            "company_location_id",
            "Company location the contact is assigned to; empty without one.",
            False,
        ),
        boolean(
            "is_main_contact", "Whether the contact is the company's main contact."
        ),
        text("title", "Contact's job title."),
    ],
}

SUMMARY_COLUMNS = [
    SHOP_ID,
    CUSTOMER_ID,
    integer(
        "shopify_order_count",
        _group("Shopify's count of the customer's orders.", "summaries"),
    ),
    decimal(
        "shopify_lifetime_spent_amount",
        _group("Shopify's lifetime spend in the customer's currency.", "summaries"),
    ),
    text(
        "shopify_lifetime_spent_currency_code",
        _group("Currency of shopify_lifetime_spent_amount.", "summaries"),
    ),
    text(
        "shopify_last_order_id",
        _group("Shopify global ID of the customer's latest order.", "summaries"),
    ),
    text(
        "shopify_predicted_spend_tier",
        _group("Shopify's predicted spend tier, such as HIGH.", "statistics"),
    ),
    text(
        "shopify_rfm_group",
        _group("Shopify's recency-frequency-monetary segment.", "statistics"),
    ),
]
ACCESS_COLUMNS = [
    SHOP_ID,
    text("field_group", "Customer field group, such as email or addresses.", False),
    text(
        "status",
        "Access result: available, access_denied, unsupported or excluded.",
        False,
    ),
]

TABLES: Tables = {
    ROOT_TABLE: CUSTOMER_COLUMNS,
    **nested(ROOT_TABLE, NESTED_TABLES),
    SUMMARIES_TABLE: SUMMARY_COLUMNS,
    ACCESS_TABLE: ACCESS_COLUMNS,
}

DATASET_DESCRIPTION = (
    "Raw current Shopify customer profiles and complete child collections, "
    "Shopify's summaries of every customer, and field access. Restricted "
    "personal data."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    ROOT_TABLE: "One row per (shop_id, customer_id): the latest complete profile.",
    "customers__tax_exemptions": "One row per tax exemption code, by position.",
    "customers__addresses": "One row per customer address, replaced with the customer.",
    "customers__tags": "One row per customer tag, by position.",
    "customers__metafields": (
        "One row per customer metafield whose namespace and key are approved."
    ),
    "customers__company_contacts": (
        "One row per (B2B company contact, location) assignment."
    ),
    SUMMARIES_TABLE: (
        "One row per customer Shopify has now, with Shopify's order count, spend "
        "and statistics; replaced by each load."
    ),
    ACCESS_TABLE: (
        "One row per field group: whether Shopify granted it to the latest load."
    ),
}


ApprovedMetafields = frozenset[tuple[str, str]]


def metafield_is_collected(
    namespace: str,
    key: str,
    approved: ApprovedMetafields = frozenset(),
) -> bool:
    """Fail closed: only an exact approved (namespace, key) pair is collected.

    The credential prefix denylist applies even to an approved pair.
    """
    if metafield_excluded(namespace):
        return False
    return (namespace, key) in approved
