"""Deterministic Admin GraphQL fake for offline discount tests."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from analytics_ingestion.kit.runtime import Target
from analytics_ingestion.shopify.client import HttpResponse
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    load_object,
)
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.settings import Settings, ShopifyCredentials
from tests.shopify_fakes import DOMAIN, SHOP

CODE_NODE = "gid://shopify/DiscountCodeNode/"
AUTOMATIC_NODE = "gid://shopify/DiscountAutomaticNode/"
SIDES = ("customerGets", "customerBuys")
ITEM_LISTS = ("products", "productVariants", "collections")


def code(number: int, text: str | None = None) -> JsonObject:
    return {
        "id": f"gid://shopify/DiscountRedeemCode/{number}",
        "code": text or f"CODE{number}",
        "createdAt": "2026-10-01T00:10:00Z",
        "createdBy": {"id": "gid://shopify/App/9"},
    }


def _common(title: str, updated: str, ends: str | None) -> JsonObject:
    return {
        "title": title,
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "startsAt": "2026-09-01T00:00:00Z",
        "endsAt": ends,
        "tags": [],
        "discountClasses": ["PRODUCT"],
        "combinesWith": {
            "orderDiscounts": True,
            "productDiscounts": False,
            "shippingDiscounts": True,
        },
        "context": {"__typename": "DiscountBuyerSelectionAll", "all": "ALL"},
    }


def _items(kind: str, ids: list[str]) -> JsonObject:
    if kind == "DiscountCollections":
        return {"__typename": kind, "collections": [{"id": i} for i in ids]}
    if kind == "DiscountProducts":
        return {
            "__typename": kind,
            "products": [{"id": i} for i in ids if "/Product/" in i],
            "productVariants": [{"id": i} for i in ids if "/ProductVariant/" in i],
        }
    return {"__typename": "AllDiscountItems"}


def basic_code(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    title: str = "WELCOME",
    percentage: float = 0.35,
    codes: list[JsonObject] | None = None,
    products: list[int] | None = None,
    ends: str | None = None,
    active: bool = True,
    metafields: list[JsonObject] | None = None,
) -> JsonObject:
    """A code discount: ``percentage`` off ``products``, or off everything."""
    ids = [f"gid://shopify/Product/{n}" for n in products or []]
    return {
        "id": f"{CODE_NODE}{number}",
        "active": active,
        "metafields": metafields or [],
        "codes": codes if codes is not None else [code(number * 1000)],
        "discount": {
            "__typename": "DiscountCodeBasic",
            **_common(title, updated, ends),
            "context": {
                "__typename": "DiscountCustomers",
                "customers": [{"id": "gid://shopify/Customer/5"}],
            },
            "appliesOncePerCustomer": True,
            "usageLimit": 1,
            "codeRecurringCycleLimit": None,
            "customerGets": {
                "appliesOnOneTimePurchase": True,
                "appliesOnSubscription": False,
                "items": _items("DiscountProducts" if ids else "", ids),
                "value": {"__typename": "DiscountPercentage", "percentage": percentage},
            },
            "minimumRequirement": {
                "__typename": "DiscountMinimumSubtotal",
                "greaterThanOrEqualToSubtotal": {
                    "amount": "50.0",
                    "currencyCode": "USD",
                },
            },
        },
    }


def free_shipping_code(
    number: int, updated: str = "2026-10-01T00:30:00Z"
) -> JsonObject:
    return {
        "id": f"{CODE_NODE}{number}",
        "active": True,
        "metafields": [],
        "codes": [code(number * 1000, "SHIPFREE")],
        "discount": {
            "__typename": "DiscountCodeFreeShipping",
            **_common("Free shipping", updated, None),
            "discountClasses": ["SHIPPING"],
            "appliesOncePerCustomer": False,
            "usageLimit": None,
            "codeRecurringCycleLimit": 1,
            "appliesOnOneTimePurchase": True,
            "appliesOnSubscription": True,
            "minimumRequirement": {
                "__typename": "DiscountMinimumQuantity",
                "greaterThanOrEqualToQuantity": "2",
            },
            "maximumShippingPrice": {"amount": "20.0", "currencyCode": "USD"},
            "destinationSelection": {
                "__typename": "DiscountCountries",
                "countries": ["US", "CA"],
                "includeRestOfWorld": False,
            },
        },
    }


def bxgy_automatic(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    buys: list[int] | None = None,
    gets: list[int] | None = None,
) -> JsonObject:
    """Buy two from ``buys`` collections, get one from ``gets`` free."""
    return {
        "id": f"{AUTOMATIC_NODE}{number}",
        "active": True,
        "metafields": [],
        "discount": {
            "__typename": "DiscountAutomaticBxgy",
            **_common("BOGO", updated, "2026-12-01T00:00:00Z"),
            "usesPerOrderLimit": 1,
            "customerGets": {
                "appliesOnOneTimePurchase": True,
                "appliesOnSubscription": False,
                "items": _items(
                    "DiscountCollections",
                    [f"gid://shopify/Collection/{n}" for n in gets or [1]],
                ),
                "value": {
                    "__typename": "DiscountOnQuantity",
                    "quantity": {"quantity": "1"},
                    "effect": {"__typename": "DiscountPercentage", "percentage": 1.0},
                },
            },
            "customerBuys": {
                "isOneTimePurchase": True,
                "isSubscription": False,
                "items": _items(
                    "DiscountCollections",
                    [f"gid://shopify/Collection/{n}" for n in buys or [1]],
                ),
                "value": {"__typename": "DiscountQuantity", "quantity": "2"},
            },
        },
    }


def app_automatic(number: int, updated: str = "2026-10-01T00:30:00Z") -> JsonObject:
    return {
        "id": f"{AUTOMATIC_NODE}{number}",
        "active": True,
        "metafields": [],
        "discount": {
            "__typename": "DiscountAutomaticApp",
            **_common("Bundles", updated, None),
            "recurringCycleLimit": 1,
            "appliesOnOneTimePurchase": True,
            "appliesOnSubscription": True,
            "appDiscountType": {
                "app": {"id": "gid://shopify/App/7", "title": "Bundler"},
                "appKey": "bundler-key",
                "functionId": "function-1",
                "title": "Bundle discount",
                "description": None,
            },
        },
    }


def _page(nodes: list[JsonObject], start: int, size: int) -> JsonObject:
    more = start + size < len(nodes)
    return {
        "nodes": nodes[start : start + size],
        "pageInfo": {
            "hasNextPage": more,
            "endCursor": str(start + size) if more else None,
        },
    }


def _number(identity: object) -> int:
    return int(str(identity).rsplit("/", 1)[1])


@dataclass
class FakeDiscountShop:
    """In-memory shop; tests mutate fields to inject source behavior.
    ``child_size`` is the page size of every nested connection and
    ``code_size`` of each page of codes."""

    discounts: dict[str, JsonObject] = field(default_factory=dict)
    scopes: list[str] = field(default_factory=lambda: ["read_discounts"])
    page_size: int = 50
    child_size: int = 50
    code_size: int = 50
    on_follow: Callable[[FakeDiscountShop], None] | None = None
    calls: list[str] = field(default_factory=list)

    def add(self, data: JsonObject) -> None:
        self.discounts[str(data["id"])] = data

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, headers, timeout
        request = load_object(body, "request")
        variables = as_object(request.get("variables", {}), "variables")
        payload = {"data": self._route(str(request["query"]), variables)}
        return HttpResponse(200, API_VERSION, None, json.dumps(payload).encode())

    def _route(self, query: str, variables: JsonObject) -> JsonObject:
        if "currentAppInstallation" in query:
            return {
                "shop": {"id": SHOP, "myshopifyDomain": DOMAIN},
                "currentAppInstallation": {
                    "accessScopes": [{"handle": s} for s in self.scopes]
                },
            }
        if "nodes(ids" in query:
            self.calls.append("by_id")
            ids = as_list(variables["ids"], "ids")
            return {"nodes": [self._find(str(i)) for i in ids]}
        if "node(id" in query:
            return self._follow(query, variables)
        for name, codes in (("discountNodes", False), ("codeDiscountNodes", True)):
            if f"{{ {name}(first" in query:
                self.calls.append(f"{name}_page")
                search = str(variables.get("search") or "")
                ordered = sorted(
                    self.discounts.values(),
                    key=lambda n: (_updated(n), str(n["id"])),
                )
                matching = [
                    self._codes_shape(n) if codes else self._shape(n)
                    for n in ordered
                    if _matches(n, search) and (not codes or "codes" in n)
                ]
                start = int(str(variables.get("after") or 0))
                return {name: _page(matching, start, self.page_size)}
        raise AssertionError(f"unrouted query: {query[:60]}")

    def _follow(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("follow")
        if self.on_follow is not None:
            self.on_follow(self)
        identity = str(variables["id"])
        data = self.discounts.get(identity)
        if data is None:
            return {"node": None}
        if "codes(first" in query:
            self.calls.append("codes")
            match = re.fullmatch(r"id:>(\d+)", str(variables["search"]))
            assert match is not None
            after = [
                c for c in _objs(data["codes"]) if _number(c["id"]) > int(match[1])
            ]
            page = _page(after, 0, self.code_size)
            discount = {"__typename": _discount(data)["__typename"], "codes": page}
            return {"node": {"id": identity, "discount": discount}}
        start = int(str(variables["after"]))
        if "metafields(first" in query:
            nodes = _objs(data["metafields"])
            return {
                "node": {
                    "id": identity,
                    "metafields": _page(nodes, start, self.child_size),
                }
            }
        match = re.search(r"(customer\w+) \{ items \{ \.\.\. on \w+ \{ (\w+)\(", query)
        assert match is not None
        side, name = match[1], match[2]
        discount = _discount(data)
        items = as_object(as_object(discount[side], side)["items"], "items")
        page: JsonObject = {}
        if name in items:
            page = {name: _page(_objs(items[name]), start, self.child_size)}
        return {
            "node": {
                "id": identity,
                "discount": {
                    "__typename": discount["__typename"],
                    side: {"items": page},
                },
            }
        }

    def _find(self, identity: str) -> JsonObject | None:
        data = self.discounts.get(identity)
        return None if data is None else self._shape(data)

    def _shape(self, data: JsonObject) -> JsonObject:
        """A discount node as the listing and by-ID reads serve it."""
        discount = dict(_discount(data))
        for side in SIDES:
            if side not in discount:
                continue
            shaped = dict(as_object(discount[side], side))
            items = dict(as_object(shaped["items"], "items"))
            for name in ITEM_LISTS:
                if name in items:
                    items[name] = _page(_objs(items[name]), 0, self.child_size)
            shaped["items"] = items
            discount[side] = shaped
        return {
            "id": data["id"],
            "metafields": _page(_objs(data["metafields"]), 0, self.child_size),
            "discount": discount,
        }

    def _codes_shape(self, data: JsonObject) -> JsonObject:
        discount = _discount(data)
        return {
            "id": data["id"],
            "discount": {
                "__typename": discount["__typename"],
                "updatedAt": discount["updatedAt"],
                "codes": _page(_objs(data["codes"]), 0, self.code_size),
            },
        }


def _discount(data: JsonObject) -> JsonObject:
    return as_object(data["discount"], "discount")


def _updated(data: JsonObject) -> str:
    return str(_discount(data)["updatedAt"])


def _objs(value: object) -> list[JsonObject]:
    return [as_object(item, "item") for item in as_list(value, "items")]


def _matches(data: JsonObject, search: str) -> bool:
    updated = _updated(data)
    lower = re.search(r'updated_at:>="([^"]+)"', search)
    upper = re.search(r'updated_at:<"([^"]+)"', search)
    active = "status:active" not in search or data["active"] is True
    return (
        active
        and (not lower or updated >= lower[1])
        and (not upper or updated < upper[1])
    )


def discount_settings(root: Path) -> Settings:
    """Local settings that load ``root / "shopify_discounts.duckdb"``."""
    return Settings(
        credentials=ShopifyCredentials(DOMAIN, "fixture-token-not-a-secret"),
        dataset="shopify_discounts_raw",
        target=Target("shopify_discounts", "local", root, None),
    )
