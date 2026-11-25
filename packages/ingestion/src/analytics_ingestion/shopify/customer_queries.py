"""Exact Admin GraphQL documents for the raw customer source.

Selections are grouped by field group so access can be probed and recorded per
group. Every listing is sorted by ID and takes a ``$search`` that ends in
``id:>N``, so each page is a new search after the last ID read.
"""

from __future__ import annotations

from analytics_ingestion.shopify.customer_model import FIELD_GROUPS
from analytics_ingestion.shopify.graphql import METAFIELD_FIELDS, MONEY_V2
from analytics_ingestion.shopify.queries import PAGE_INFO

CUSTOMER_PAGE_SIZE = 50
# Four objects a customer at most, under the 1,000-point request limit.
SUMMARY_PAGE_SIZE = 200
ADDRESS_FIRST_PAGE = 10
ADDRESS_FOLLOW_PAGE = 50
METAFIELD_FIRST_PAGE = 25
METAFIELD_FOLLOW_PAGE = 100
ROLE_FIRST_PAGE = 10
ROLE_FOLLOW_PAGE = 50

ADDRESS_FIELDS = (
    "id firstName lastName name company phone address1 address2 zip city province "
    "provinceCode country countryCodeV2 timeZone latitude longitude "
    "coordinatesValidated validationResultSummary"
)
_CONSENT = "state optInLevel collectedFrom updatedAt sourceLocation { id }"

# Required group: a failure here fails the run.
PROFILE_FRAGMENT = (
    "id legacyResourceId createdAt updatedAt locale state verifiedEmail "
    "productSubscriberStatus dataSaleOptOut taxExempt taxExemptions "
    "defaultAddress { id }"
)

GROUP_FRAGMENTS: dict[str, str] = {
    "names": "firstName lastName displayName note",
    "email": (
        "defaultEmailAddress { emailAddress validFormat marketingState "
        "marketingOptInLevel marketingUpdatedAt sourceLocation { id } "
        "openTrackingLevel }"
    ),
    "phone": (
        f"defaultPhoneNumber {{ phoneNumber smsMarketingConsent {{ {_CONSENT} }} }}"
    ),
    "whatsapp_consent": (
        f"defaultPhoneNumber {{ whatsAppMarketingConsent {{ {_CONSENT} }} }}"
    ),
    "addresses": (
        f"addressesV2(first: {ADDRESS_FIRST_PAGE}) {{ nodes {{ {ADDRESS_FIELDS} }} "
        f"{PAGE_INFO} }}"
    ),
    "summaries": f"numberOfOrders amountSpent {MONEY_V2} lastOrder {{ id }}",
    "statistics": "statistics { predictedSpendTier rfmGroup }",
    "tags": "tags",
    "metafields": (
        f"metafields(first: {METAFIELD_FIRST_PAGE}) {{ nodes {{ {METAFIELD_FIELDS} }} "
        f"{PAGE_INFO} }}"
    ),
    "tax_id": "taxSettings { taxId }",
    "company_contacts": (
        "companyContactProfiles { id title isMainContact company { id } "
        f"roleAssignments(first: {ROLE_FIRST_PAGE}) {{ nodes {{ "
        f"companyLocation {{ id }} }} {PAGE_INFO} }} }}"
    ),
}
# Groups whose access each load probes. The ``whatsapp_consent`` group
# merges into ``defaultPhoneNumber``.
PROBED_GROUPS = tuple(GROUP_FRAGMENTS)
ALL_RECORDED_GROUPS = (*FIELD_GROUPS, "whatsapp_consent")
# Groups read for every customer in ``customer_summaries``, not with profiles.
SUMMARY_GROUPS = ("summaries", "statistics")


def customer_fragment(groups: frozenset[str]) -> str:
    parts = [PROFILE_FRAGMENT]
    phone = [g for g in ("phone", "whatsapp_consent") if g in groups]
    for name, fragment in GROUP_FRAGMENTS.items():
        if name in ("phone", "whatsapp_consent", *SUMMARY_GROUPS):
            continue
        if name in groups:
            parts.append(fragment)
    if phone:
        inner: list[str] = []
        if "phone" in phone:
            inner.append(f"phoneNumber smsMarketingConsent {{ {_CONSENT} }}")
        if "whatsapp_consent" in phone:
            inner.append(f"whatsAppMarketingConsent {{ {_CONSENT} }}")
        parts.append(f"defaultPhoneNumber {{ {' '.join(inner)} }}")
    return " ".join(parts)


def customers_page_query(groups: frozenset[str]) -> str:
    return _listing(CUSTOMER_PAGE_SIZE, customer_fragment(groups))


def summaries_page_query(groups: frozenset[str]) -> str:
    """Every customer's ID with the summary groups ``groups`` grants."""
    return _listing(
        SUMMARY_PAGE_SIZE,
        " ".join(["id", *(GROUP_FRAGMENTS[g] for g in SUMMARY_GROUPS if g in groups)]),
    )


def _listing(size: int, fragment: str) -> str:
    return (
        f"query($search: String!) {{ customers(first: {size}, query: $search, "
        f"sortKey: ID) {{ nodes {{ {fragment} }} {PAGE_INFO} }} }}"
    )


def probe_query(group: str) -> str:
    return (
        "query { customers(first: 1) { nodes { id " + GROUP_FRAGMENTS[group] + " } } }"
    )


def address_page_query() -> str:
    return (
        "query($id: ID!, $after: String) { node(id: $id) { id ... on Customer { "
        f"addressesV2(first: {ADDRESS_FOLLOW_PAGE}, after: $after) {{ nodes {{ "
        f"{ADDRESS_FIELDS} }} {PAGE_INFO} }} }} }} }}"
    )


def metafield_page_query() -> str:
    return (
        "query($id: ID!, $after: String) { node(id: $id) { id ... on Customer { "
        f"metafields(first: {METAFIELD_FOLLOW_PAGE}, after: $after) {{ nodes {{ "
        f"{METAFIELD_FIELDS} }} {PAGE_INFO} }} }} }} }}"
    )


def role_page_query() -> str:
    return (
        "query($id: ID!, $after: String) { node(id: $id) { id ... on CompanyContact { "
        f"roleAssignments(first: {ROLE_FOLLOW_PAGE}, after: $after) {{ nodes {{ "
        f"companyLocation {{ id }} }} {PAGE_INFO} }} }} }} }}"
    )
