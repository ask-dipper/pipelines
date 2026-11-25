"""Parse one complete source customer into raw rows.

A field of a group that was not selected (denied or unsupported) is NULL; the
selected groups must return every selected field, so a missing value raises.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal, InvalidOperation

from analytics_ingestion.kit.schema import DECIMAL_SCALE
from analytics_ingestion.shopify.customer_model import (
    ApprovedMetafields,
    metafield_is_collected,
)
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    gid,
    optional_bool,
    optional_instant,
    optional_object,
    optional_ref,
    optional_str,
    parse_decimal,
    required_instant,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.parse import metafield_row, tag_rows
from analytics_ingestion.shopify.pipeline import Row

# Shopify documents MailingAddress IDs with an optional model_name parameter.
_ADDRESS_GID = re.compile(
    r"gid://shopify/MailingAddress/\d+(?:\?model_name=CustomerAddress)?"
)


def address_gid(value: object, field: str) -> str:
    """Validate a MailingAddress ID, keeping the documented parameter."""
    if not isinstance(value, str) or not _ADDRESS_GID.fullmatch(value):
        raise ContractError(f"Expected MailingAddress ID: {field}")
    return value


def _default_address_id(node: JsonObject) -> str | None:
    value = selected_value(node, "defaultAddress")
    if value is None:
        return None
    return address_gid(as_object(value, "defaultAddress").get("id"), "defaultAddress")


def _coordinate(data: JsonObject, field: str) -> Decimal | None:
    value = selected_value(data, field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ContractError(f"Expected number or null: {field}")
    try:
        return round(Decimal(str(value)), DECIMAL_SCALE)
    except InvalidOperation:
        raise ContractError(f"Invalid coordinate: {field}") from None


def _consent(prefix: str, node: JsonObject | None) -> Row:
    names = (
        "state",
        "opt_in_level",
        "collected_from",
        "updated_at",
        "source_location_id",
    )
    if node is None:
        return {f"{prefix}_{name}": None for name in names}
    return {
        f"{prefix}_state": optional_str(node, "state"),
        f"{prefix}_opt_in_level": optional_str(node, "optInLevel"),
        f"{prefix}_collected_from": optional_str(node, "collectedFrom"),
        f"{prefix}_updated_at": optional_instant(node, "updatedAt"),
        f"{prefix}_source_location_id": optional_ref(
            node, "sourceLocation", "Location"
        ),
    }


def parse_address(
    shop_id: str, customer_id: str, node: JsonObject, default: str | None
) -> Row:
    address_id = address_gid(node.get("id"), "address.id")
    validated = optional_bool(node, "coordinatesValidated")
    return {
        "shop_id": shop_id,
        "customer_id": customer_id,
        "address_id": address_id,
        "is_default_address": address_id == default,
        "first_name": optional_str(node, "firstName"),
        "last_name": optional_str(node, "lastName"),
        "full_name": optional_str(node, "name"),
        "company": optional_str(node, "company"),
        "phone_number": optional_str(node, "phone"),
        "address_line_1": optional_str(node, "address1"),
        "address_line_2": optional_str(node, "address2"),
        "postal_code": optional_str(node, "zip"),
        "city": optional_str(node, "city"),
        "province_name": optional_str(node, "province"),
        "province_code": optional_str(node, "provinceCode"),
        "country_name": optional_str(node, "country"),
        "country_code": optional_str(node, "countryCodeV2"),
        "time_zone": optional_str(node, "timeZone"),
        "latitude": _coordinate(node, "latitude"),
        "longitude": _coordinate(node, "longitude"),
        "are_coordinates_validated": validated,
        "address_validation_status": optional_str(node, "validationResultSummary"),
    }


def parse_contact(
    shop_id: str,
    customer_id: str,
    node: JsonObject,
    locations: Sequence[JsonObject],
) -> list[Row]:
    contact_id = gid(node.get("id"), "CompanyContact", "contact.id")
    company = as_object(node.get("company"), "company")
    company_id = gid(company.get("id"), "Company", "company.id")
    location_ids = sorted(
        {
            gid(
                as_object(item.get("companyLocation"), "location").get("id"),
                "CompanyLocation",
                "location.id",
            )
            for item in locations
            if item.get("companyLocation") is not None
        }
    )
    return [
        {
            "shop_id": shop_id,
            "customer_id": customer_id,
            "company_contact_id": contact_id,
            "company_id": company_id,
            "company_location_id": location,
            "is_main_contact": optional_bool(node, "isMainContact"),
            "title": optional_str(node, "title"),
        }
        for location in location_ids or [""]
    ]


def _names(node: JsonObject) -> Row:
    return {
        "first_name": optional_str(node, "firstName"),
        "last_name": optional_str(node, "lastName"),
        "display_name": optional_str(node, "displayName"),
        "customer_note": optional_str(node, "note"),
    }


def _email(node: JsonObject) -> Row:
    email = optional_object(node, "defaultEmailAddress")
    if email is None:
        return {}
    return {
        "email_address": optional_str(email, "emailAddress"),
        "is_email_format_valid": optional_bool(email, "validFormat"),
        "email_marketing_state": optional_str(email, "marketingState"),
        "email_marketing_opt_in_level": optional_str(email, "marketingOptInLevel"),
        "email_marketing_updated_at": optional_instant(email, "marketingUpdatedAt"),
        "email_marketing_source_location_id": optional_ref(
            email, "sourceLocation", "Location"
        ),
        "email_open_tracking_level": optional_str(email, "openTrackingLevel"),
    }


def _phone(node: JsonObject, groups: frozenset[str]) -> Row:
    phone = optional_object(node, "defaultPhoneNumber")
    if phone is None:
        return {}
    fields: Row = {}
    if "phone" in groups:
        fields["phone_number"] = optional_str(phone, "phoneNumber")
        fields.update(
            _consent("sms_marketing", optional_object(phone, "smsMarketingConsent"))
        )
    if "whatsapp_consent" in groups:
        fields.update(
            _consent(
                "whatsapp_marketing",
                optional_object(phone, "whatsAppMarketingConsent"),
            )
        )
    return fields


def _summaries(node: JsonObject) -> Row:
    count = optional_str(node, "numberOfOrders")
    if count is not None and not count.isdigit():
        raise ContractError("Expected unsigned integer: numberOfOrders")
    fields: Row = {"shopify_order_count": None if count is None else int(count)}
    spent = optional_object(node, "amountSpent")
    if spent is not None:
        fields["shopify_lifetime_spent_amount"] = parse_decimal(
            spent.get("amount"), "amountSpent.amount"
        )
        fields["shopify_lifetime_spent_currency_code"] = required_str(
            spent, "currencyCode"
        )
    fields["shopify_last_order_id"] = optional_ref(node, "lastOrder", "Order")
    return fields


def _statistics(node: JsonObject) -> Row:
    stats = optional_object(node, "statistics")
    if stats is None:
        return {}
    return {
        "shopify_predicted_spend_tier": optional_str(stats, "predictedSpendTier"),
        "shopify_rfm_group": optional_str(stats, "rfmGroup"),
    }


def _tax_id(node: JsonObject) -> Row:
    settings = optional_object(node, "taxSettings")
    if settings is None:
        return {}
    return {"tax_id": optional_str(settings, "taxId")}


def _selected_fields(node: JsonObject, groups: frozenset[str]) -> Row:
    """Customer fields of the selected groups, parsed in group order."""
    fields: Row = {}
    if "names" in groups:
        fields.update(_names(node))
    if "email" in groups:
        fields.update(_email(node))
    if groups & {"phone", "whatsapp_consent"}:
        fields.update(_phone(node, groups))
    if "tax_id" in groups:
        fields.update(_tax_id(node))
    return fields


def _base_row(
    keys: Row, node: JsonObject, updated_at: datetime, default_address: str | None
) -> Row:
    """Fields every query selects, with each group's fields NULL or empty."""
    exemptions = [
        {
            "shop_id": keys["shop_id"],
            "customer_id": keys["customer_id"],
            "position": index,
            "code": str(code),
        }
        for index, code in enumerate(
            as_list(node.get("taxExemptions"), "taxExemptions")
        )
    ]
    return {
        **keys,
        "legacy_id": required_str(node, "legacyResourceId"),
        "created_at": required_instant(node, "createdAt"),
        "updated_at": updated_at,
        "locale": optional_str(node, "locale"),
        "account_state": optional_str(node, "state"),
        "is_email_verified": optional_bool(node, "verifiedEmail"),
        "product_subscriber_status": optional_str(node, "productSubscriberStatus"),
        "is_data_sale_opted_out": optional_bool(node, "dataSaleOptOut"),
        "is_tax_exempt": optional_bool(node, "taxExempt"),
        "default_address_id": default_address,
        "first_name": None,
        "last_name": None,
        "display_name": None,
        "customer_note": None,
        "email_address": None,
        "is_email_format_valid": None,
        "email_marketing_state": None,
        "email_marketing_opt_in_level": None,
        "email_marketing_updated_at": None,
        "email_marketing_source_location_id": None,
        "email_open_tracking_level": None,
        "phone_number": None,
        **_consent("sms_marketing", None),
        **_consent("whatsapp_marketing", None),
        "tax_id": None,
        "tax_exemptions": exemptions,
        "addresses": [],
        "tags": [],
        "metafields": [],
        "company_contacts": [],
    }


def _addresses(
    shop_id: str,
    customer_id: str,
    addresses: Sequence[JsonObject],
    default_address: str | None,
) -> list[Row]:
    parsed = [
        parse_address(shop_id, customer_id, a, default_address) for a in addresses
    ]
    if default_address is not None and not any(a["is_default_address"] for a in parsed):
        raise ContractError("Default address is missing from addresses")
    return parsed


def parse_customer(
    shop_id: str,
    node: JsonObject,
    groups: frozenset[str],
    addresses: Sequence[JsonObject],
    metafields: Sequence[JsonObject],
    contacts: Sequence[tuple[JsonObject, list[JsonObject]]],
    approved_metafields: ApprovedMetafields = frozenset(),
) -> Row:
    """Content for one customer. ``groups`` are the groups the query selected.

    Only metafields whose (namespace, key) is in ``approved_metafields`` keep
    their values.
    """
    customer_id = gid(node.get("id"), "Customer", "customer.id")
    updated_at = required_instant(node, "updatedAt")
    keys: Row = {"shop_id": shop_id, "customer_id": customer_id}
    default_address = _default_address_id(node)
    row = _base_row(keys, node, updated_at, default_address)
    row.update(_selected_fields(node, groups))
    if "tags" in groups:
        row["tags"] = tag_rows(keys, node)
    if "addresses" in groups:
        row["addresses"] = _addresses(shop_id, customer_id, addresses, default_address)
    if "metafields" in groups:
        row["metafields"] = [
            metafield_row(keys, m)
            for m in metafields
            if metafield_is_collected(
                required_str(m, "namespace"),
                required_str(m, "key"),
                approved_metafields,
            )
        ]
    if "company_contacts" in groups:
        row["company_contacts"] = [
            item
            for contact, locations in contacts
            for item in parse_contact(shop_id, customer_id, contact, locations)
        ]
    return row


def parse_summary(shop_id: str, node: JsonObject, groups: frozenset[str]) -> Row:
    """Shopify's summaries of one customer; NULL for a group not granted."""
    row: Row = {
        "shop_id": shop_id,
        "customer_id": gid(node.get("id"), "Customer", "customer.id"),
        "shopify_order_count": None,
        "shopify_lifetime_spent_amount": None,
        "shopify_lifetime_spent_currency_code": None,
        "shopify_last_order_id": None,
        "shopify_predicted_spend_tier": None,
        "shopify_rfm_group": None,
    }
    if "summaries" in groups:
        row.update(_summaries(node))
    if "statistics" in groups:
        row.update(_statistics(node))
    return row
