"""Raw customer contract: table and column declarations, and row parsing.

Physical tables in the customer dataset (``SHOPIFY_CUSTOMERS_DATASET``):

======================================  =====================================
Table                                   Content
======================================  =====================================
``customers``                           One row per (shop_id, customer_id)
``customers__tax_exemptions``           Source tax-exemption codes
``customers__addresses``                Every ``addressesV2`` address
``customers__tags``                     Tags, original values
``customers__metafields``               Accessible metafield values
``customers__company_contacts``         B2B contact/location links
``customer_batch_evidence``             One row per successful run
``customer_field_access``               Access result per field group per run
``customer_metafield_inventory``        Namespace/key counts per run, no values
``customer_source_status``              Availability per customer, no PII
``shopify_customer_rejects``            Customers that broke the contract
======================================  =====================================

Every child row carries ``shop_id`` and ``customer_id``; consumers never need
dlt's ``_dlt_*`` keys. Columns of a field group Shopify denied are NULL; the
``customer_field_access`` table distinguishes that from a source NULL.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import (
    BATCH_ID,
    POSITION,
    SHOP_ID,
    Tables,
    boolean,
    decimal,
    integer,
    metafield_columns,
    nested,
    provenance,
    reject_columns,
    source_metadata,
    text,
    timestamp,
)
from analytics_ingestion.shopify.parse import metafield_excluded
from analytics_ingestion.shopify.pipeline import Column

ROOT_TABLE = "customers"
REJECTS_TABLE = "shopify_customer_rejects"
EVIDENCE_TABLE = "customer_batch_evidence"
ACCESS_TABLE = "customer_field_access"
INVENTORY_TABLE = "customer_metafield_inventory"
STATUS_TABLE = "customer_source_status"

# Field groups whose access is checked on every run. ``profile`` is required.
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

METADATA_COLUMNS = [
    *provenance("customer", "refresh, lookback, reextract or sweep"),
    *source_metadata("customer"),
]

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
    text("tax_id", _group("Customer tax registration ID.", "tax_id")),
    *METADATA_COLUMNS,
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

REJECT_COLUMNS = reject_columns(
    CUSTOMER_ID, "Shopify updated_at of the rejected customer version."
)
EVIDENCE_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    text("kind", "Run kind: refresh, lookback, reextract or sweep.", False),
    text("window_field", "Customer timestamp the window filters: updated_at.", False),
    timestamp("window_start", "Inclusive UTC start of the covered window.", False),
    timestamp(
        "window_end",
        "Exclusive UTC end of the covered window.",
        False,
    ),
    text(
        "status", "Run status; complete, since only successful runs write rows.", False
    ),
    text(
        "completeness",
        "complete, or partial when customers changed during the read and were skipped.",
        False,
    ),
    boolean("is_full_sweep", "Whether the run read every customer.", False),
    timestamp("observed_started_at", "UTC instant extraction started."),
    timestamp("observed_finished_at", "UTC instant extraction finished."),
    timestamp(
        "completed_at", "UTC instant the run recorded this evidence after its load."
    ),
    integer("customers_observed", "Complete customers the run read and loaded."),
    integer(
        "rejects", "Customers still rejected after the run, including older rejects."
    ),
    integer("pages", "Source pages the run read."),
    text("load_ids", "Comma-separated dlt load IDs the run committed."),
    text("api_version", "Shopify Admin API version the run used.", False),
    text("query_version", "Fingerprint of the GraphQL query documents used.", False),
    integer("extraction_revision", "Raw contract revision of the run's parser."),
]
ACCESS_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    text("field_group", "Customer field group, such as email or addresses.", False),
    text(
        "status",
        "Access result: available, access_denied, unsupported or excluded.",
        False,
    ),
    timestamp("checked_at", "UTC instant the run checked access.", False),
]
INVENTORY_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    text("namespace", "Metafield namespace seen on customers.", False),
    text("key", "Metafield key within its namespace.", False),
    text("type", "Metafield value type.", False),
    integer("customers", "Customers the run saw with this metafield.", False),
    boolean("collected", "Whether the run kept this metafield's values.", False),
]
STATUS_COLUMNS = [
    SHOP_ID,
    CUSTOMER_ID,
    text(
        "status",
        "confirmed_unavailable, unknown (a direct read returned it) or available.",
        False,
    ),
    timestamp(
        "checked_at", "UTC instant the reconciliation recorded the status.", False
    ),
    text("batch_id", "Dagster run ID of the reconciliation run.", False),
    text("detail", "Evidence for the status, such as the direct-read result.", False),
]

TABLES: Tables = {
    ROOT_TABLE: CUSTOMER_COLUMNS,
    **nested(ROOT_TABLE, NESTED_TABLES),
    REJECTS_TABLE: REJECT_COLUMNS,
    EVIDENCE_TABLE: EVIDENCE_COLUMNS,
    ACCESS_TABLE: ACCESS_COLUMNS,
    INVENTORY_TABLE: INVENTORY_COLUMNS,
    STATUS_TABLE: STATUS_COLUMNS,
}

DATASET_DESCRIPTION = (
    "Raw current Shopify customer profiles and complete child collections, "
    "with run, access and availability evidence. Restricted personal data."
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
    REJECTS_TABLE: "One row per customer version that failed the field contract.",
    EVIDENCE_TABLE: (
        "One row per successful customer run, written after its customers load."
    ),
    ACCESS_TABLE: "One row per field group per run: whether Shopify granted it.",
    INVENTORY_TABLE: (
        "One row per metafield namespace, key and type seen in a run; no values."
    ),
    STATUS_TABLE: (
        "One row per customer the sweep reconciliation found missing or back. "
        "Holds no personal data."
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
