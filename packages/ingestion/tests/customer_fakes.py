"""Deterministic Admin GraphQL fake for offline customer tests."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from analytics_ingestion.shopify.client import HttpResponse
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.settings import (
    Settings,
)
from tests.shopify_fakes import (
    graphql_post,
    local_settings,
    matches_window,
    objs,
    scopes_reply,
)

# Query keyword that selects each group, and the node keys it owns.
GROUP_KEYWORDS = {
    "names": ("displayName", ["firstName", "lastName", "displayName", "note"]),
    "email": ("defaultEmailAddress", ["defaultEmailAddress"]),
    "addresses": ("addressesV2(first", ["addressesV2"]),
    "summaries": ("numberOfOrders", ["numberOfOrders", "amountSpent", "lastOrder"]),
    "statistics": ("statistics", ["statistics"]),
    "tags": (" tags", ["tags"]),
    "metafields": ("metafields(first", ["metafields"]),
    "tax_id": ("taxSettings", ["taxSettings"]),
    "company_contacts": ("companyContactProfiles", ["companyContactProfiles"]),
}


def consent(state: str = "SUBSCRIBED") -> JsonObject:
    return {
        "state": state,
        "optInLevel": "SINGLE_OPT_IN",
        "collectedFrom": "OTHER",
        "updatedAt": "2026-10-01T00:00:00Z",
        "sourceLocation": {"id": "gid://shopify/Location/1"},
    }


def address(number: int, city: str = "Springfield") -> JsonObject:
    return {
        "id": f"gid://shopify/MailingAddress/{number}",
        "firstName": "Ada",
        "lastName": "Lovelace",
        "name": "Ada Lovelace",
        "company": None,
        "phone": "+15550100",
        "address1": f"{number} Main St",
        "address2": None,
        "zip": "12345",
        "city": city,
        "province": "Oregon",
        "provinceCode": "OR",
        "country": "United States",
        "countryCodeV2": "US",
        "timeZone": "America/Los_Angeles",
        "latitude": 44.5,
        "longitude": -123.25,
        "coordinatesValidated": True,
        "validationResultSummary": "NO_ISSUES",
    }


def metafield(
    number: int, namespace: str = "custom", key: str = "birthday"
) -> JsonObject:
    return {
        "id": f"gid://shopify/Metafield/{number}",
        "namespace": namespace,
        "key": key,
        "type": "single_line_text_field",
        "value": f"value-{number}",
        "createdAt": "2026-10-01T00:00:00Z",
        "updatedAt": "2026-10-01T00:00:00Z",
    }


def customer(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    addresses: list[JsonObject] | None = None,
    tags: list[str] | None = None,
    metafields: list[JsonObject] | None = None,
    contacts: list[JsonObject] | None = None,
) -> JsonObject:
    found = addresses if addresses is not None else [address(number * 100)]
    return {
        "id": f"gid://shopify/Customer/{number}",
        "legacyResourceId": str(number),
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "locale": "en",
        "state": "ENABLED",
        "verifiedEmail": True,
        "productSubscriberStatus": "NEVER_SUBSCRIBED",
        "dataSaleOptOut": False,
        "taxExempt": True,
        "taxExemptions": ["CA_BC_RESELLER_EXEMPTION"],
        "defaultAddress": {"id": found[0]["id"]} if found else None,
        "firstName": "Ada",
        "lastName": "Lovelace",
        "displayName": "Ada Lovelace",
        "note": "Prefers email",
        "defaultEmailAddress": {
            "emailAddress": f"ada{number}@example.invalid",
            "validFormat": True,
            "marketingState": "SUBSCRIBED",
            "marketingOptInLevel": "SINGLE_OPT_IN",
            "marketingUpdatedAt": "2026-10-01T00:00:00Z",
            "sourceLocation": None,
            "openTrackingLevel": "OPTED_IN",
        },
        "defaultPhoneNumber": {
            "phoneNumber": "+15550100",
            "smsMarketingConsent": consent(),
            "whatsAppMarketingConsent": None,
        },
        "addressesV2": found,
        "numberOfOrders": "3",
        "amountSpent": {"amount": "123.456789012", "currencyCode": "USD"},
        "lastOrder": {"id": "gid://shopify/Order/9"},
        "statistics": {"predictedSpendTier": "HIGH", "rfmGroup": "CHAMPIONS"},
        "tags": tags if tags is not None else ["vip", "Wholesale"],
        "metafields": metafields if metafields is not None else [],
        "taxSettings": {"taxId": "TAX-1"},
        "companyContactProfiles": contacts or [],
    }


def contact(number: int, locations: list[int]) -> JsonObject:
    return {
        "id": f"gid://shopify/CompanyContact/{number}",
        "title": "Buyer",
        "isMainContact": True,
        "company": {"id": "gid://shopify/Company/7"},
        "roleAssignments": [
            {"companyLocation": {"id": f"gid://shopify/CompanyLocation/{n}"}}
            for n in locations
        ],
    }


def _connection(
    nodes: list[JsonObject], query: str, key: str, after: str | None
) -> JsonObject:
    match = re.search(rf"{re.escape(key)}\(first: (\d+)", query)
    size = int(match[1]) if match else 50
    start = int(after) if after else 0
    page = nodes[start : start + size]
    more = start + size < len(nodes)
    return {
        "nodes": page,
        "pageInfo": {
            "hasNextPage": more,
            "endCursor": str(start + size) if more else None,
        },
    }


@dataclass
class FakeCustomerShop:
    """In-memory shop; tests mutate fields to inject source behavior."""

    customers: dict[str, JsonObject] = field(default_factory=dict)
    scopes: list[str] = field(default_factory=lambda: ["read_customers"])
    denied: set[str] = field(default_factory=set)
    unsupported: set[str] = field(default_factory=set)
    page_size: int = 50
    served_version: str = API_VERSION
    hidden: set[str] = field(default_factory=set)  # present but not listed
    deny_reads: bool = False
    on_page: Callable[[FakeCustomerShop], None] | None = None
    calls: list[str] = field(default_factory=list)

    def add(self, data: JsonObject) -> None:
        self.customers[str(data["id"])] = data

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, headers, timeout
        return graphql_post(body, self._route, self.served_version, enveloped=True)

    def _error(self, code: str) -> JsonObject:
        return {"errors": [{"message": "no", "extensions": {"code": code}}]}

    def _route(self, query: str, variables: JsonObject) -> JsonObject:
        if "currentAppInstallation" in query:
            return {"data": scopes_reply(self.scopes)}
        if "customers(first: 1)" in query:
            return self._probe_query(query)
        if self.deny_reads:
            return self._error("ACCESS_DENIED")
        if "... on Customer { id updatedAt }" in query:
            return self._presence(variables)
        if "nodes(ids" in query:
            return self._by_id(query, variables)
        if "... on CompanyContact" in query:
            return self._roles(query, variables)
        if "node(id" in query:
            return self._follow(query, variables)
        if "customers(" in query:
            return self._page(query, variables)
        raise AssertionError(f"unrouted query: {query[:60]}")

    def _probe_query(self, query: str) -> JsonObject:
        self.calls.append("probe")
        for group, (keyword, _) in GROUP_KEYWORDS.items():
            if keyword in query:
                return self._probe(group)
        if "smsMarketingConsent" in query:
            return self._probe("phone")
        if "whatsAppMarketingConsent" in query:
            return self._probe("whatsapp_consent")
        raise AssertionError("unknown probe")

    def _presence(self, variables: JsonObject) -> JsonObject:
        self.calls.append("presence")
        ids = [str(i) for i in _list(variables["ids"])]
        return {
            "data": {
                "nodes": [
                    {"id": i, "updatedAt": self.customers[i]["updatedAt"]}
                    if i in self.customers
                    else None
                    for i in ids
                ]
            }
        }

    def _by_id(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("by_id")
        ids = [str(i) for i in _list(variables["ids"])]
        return {
            "data": {
                "nodes": [
                    self._shape(self.customers[i], query)
                    if i in self.customers
                    else None
                    for i in ids
                ]
            }
        }

    def _roles(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("roles")
        for data in self.customers.values():
            for item in objs(data["companyContactProfiles"]):
                if item["id"] == variables["id"]:
                    return {
                        "data": {
                            "node": {
                                "id": item["id"],
                                "roleAssignments": _connection(
                                    objs(item["roleAssignments"]),
                                    query,
                                    "roleAssignments",
                                    _after(variables),
                                ),
                            }
                        }
                    }
        return {"data": {"node": None}}

    def _follow(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("follow")
        key = "addressesV2" if "addressesV2" in query else "metafields"
        found = self.customers.get(str(variables["id"]))
        if found is None:
            return {"data": {"node": None}}
        return {
            "data": {
                "node": {
                    "id": found["id"],
                    key: _connection(objs(found[key]), query, key, _after(variables)),
                }
            }
        }

    def _page(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("page")
        if self.on_page is not None:
            self.on_page(self)
        search = str(variables.get("search") or "")
        ordered = sorted(
            (c for i, c in self.customers.items() if i not in self.hidden),
            key=lambda c: (str(c["updatedAt"]), str(c["id"])),
        )
        matching = [c for c in ordered if matches_window(str(c["updatedAt"]), search)]
        start = int(_after(variables) or 0)
        page = matching[start : start + self.page_size]
        more = start + self.page_size < len(matching)
        return {
            "data": {
                "customers": {
                    "nodes": [self._shape(c, query) for c in page],
                    "pageInfo": {
                        "hasNextPage": more,
                        "endCursor": str(start + self.page_size) if more else None,
                    },
                }
            }
        }

    def _probe(self, group: str) -> JsonObject:
        if group in self.denied:
            return self._error("ACCESS_DENIED")
        if group in self.unsupported:
            return self._error("undefinedField")
        return {"data": {"customers": {"nodes": []}}}

    def _shape(self, data: JsonObject, query: str) -> JsonObject:
        shaped = dict(data)
        for keyword, keys in GROUP_KEYWORDS.values():
            if keyword not in query:
                for key in keys:
                    shaped.pop(key, None)
        _shape_phone(shaped, query)
        if "addressesV2" in shaped:
            shaped["addressesV2"] = _connection(
                objs(data["addressesV2"]), query, "addressesV2", None
            )
        if "metafields" in shaped:
            shaped["metafields"] = _connection(
                objs(data["metafields"]), query, "metafields", None
            )
        if "companyContactProfiles" in shaped:
            shaped["companyContactProfiles"] = [
                {
                    **item,
                    "roleAssignments": _connection(
                        objs(item["roleAssignments"]), query, "roleAssignments", None
                    ),
                }
                for item in objs(data["companyContactProfiles"])
            ]
        return shaped


def _shape_phone(shaped: JsonObject, query: str) -> None:
    """Keep the default phone fields that the SMS and WhatsApp groups select."""
    phone = shaped.get("defaultPhoneNumber")
    if phone is not None:
        kept = dict(as_object(phone, "phone"))
        if "smsMarketingConsent" not in query:
            kept.pop("smsMarketingConsent", None)
            kept.pop("phoneNumber", None)
        if "whatsAppMarketingConsent" not in query:
            kept.pop("whatsAppMarketingConsent", None)
        shaped["defaultPhoneNumber"] = kept
    elif "smsMarketingConsent" not in query and "whatsAppMarketingConsent" not in query:
        shaped.pop("defaultPhoneNumber", None)


def _list(value: object) -> list[object]:
    assert isinstance(value, list)
    return list(value)  # pyright: ignore[reportUnknownArgumentType]  # isinstance narrows object to list[Unknown].


def _after(variables: JsonObject) -> str | None:
    value = variables.get("after")
    return None if value is None else str(value)


def customer_settings(root: Path) -> Settings:
    """Local settings that load ``root / "shopify_customers.duckdb"``."""
    return local_settings("shopify_customers", root)
