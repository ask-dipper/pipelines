"""Deterministic Admin GraphQL fake for offline product catalog tests."""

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

# Nested connections of each GraphQL type; the fake stores them as lists.
CONNECTIONS = {
    "Product": ["media", "metafields", "resourcePublicationsV2", "variants"],
    "ProductVariant": ["metafields"],
    "Collection": ["metafields", "products", "resourcePublicationsV2"],
}
ONLINE_STORE = "gid://shopify/Publication/1"


def listing(publication: str = ONLINE_STORE, published: bool = True) -> JsonObject:
    return {
        "isPublished": published,
        "publishDate": "2026-09-01T00:00:00Z",
        "publication": {"id": publication},
    }


def image(number: int) -> JsonObject:
    source = {"url": f"https://cdn.example.invalid/{number}.png", "width": 800}
    return {
        "id": f"gid://shopify/MediaImage/{number}",
        "mediaContentType": "IMAGE",
        "status": "READY",
        "alt": f"Image {number}",
        "preview": {"image": {**source, "height": 600}},
        "image": {**source, "height": 600},
    }


def variant(
    number: int,
    price: str = "19.99",
    size: str = "Large",
    metafields: list[JsonObject] | None = None,
) -> JsonObject:
    return {
        "id": f"gid://shopify/ProductVariant/{number}",
        "legacyResourceId": str(number),
        "title": size,
        "displayName": f"Blanket - {size}",
        "sku": f"SKU-{number}",
        "barcode": None,
        "position": 1,
        "price": price,
        "compareAtPrice": "29.99",
        "taxable": True,
        "inventoryItem": {"id": f"gid://shopify/InventoryItem/{number}"},
        "inventoryPolicy": "DENY",
        "inventoryQuantity": 12,
        "sellableOnlineQuantity": 12,
        "availableForSale": True,
        "requiresComponents": False,
        "showUnitPrice": False,
        "unitPrice": None,
        "unitPriceMeasurement": None,
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": "2026-10-01T00:30:00Z",
        "selectedOptions": [
            {
                "name": "Size",
                "value": size,
                "optionValue": {"id": f"gid://shopify/ProductOptionValue/{number}"},
            }
        ],
        "media": {"nodes": []},
        "metafields": metafields or [],
    }


def product(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    title: str = "Blanket",
    variants: list[JsonObject] | None = None,
    media: list[JsonObject] | None = None,
    metafields: list[JsonObject] | None = None,
    tags: list[str] | None = None,
) -> JsonObject:
    money = {"amount": "19.99", "currencyCode": "USD"}
    found = variants if variants is not None else [variant(number * 100)]
    return {
        "id": f"gid://shopify/Product/{number}",
        "legacyResourceId": str(number),
        "title": title,
        "handle": f"blanket-{number}",
        "descriptionHtml": "<p>Soft.</p>",
        "vendor": "Example",
        "productType": "Blanket",
        "status": "ACTIVE",
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "publishedAt": "2026-09-01T00:00:00Z",
        "templateSuffix": None,
        "giftCardTemplateSuffix": None,
        "isGiftCard": False,
        "hasOnlyDefaultVariant": False,
        "hasOutOfStockVariants": False,
        "hasVariantsThatRequiresComponents": False,
        "requiresSellingPlan": False,
        "tracksInventory": True,
        "totalInventory": 12,
        "variantsCount": {"count": len(found)},
        "mediaCount": {"count": len(media or [])},
        "onlineStoreUrl": None,
        "onlineStorePreviewUrl": None,
        "seo": {"title": None, "description": None},
        "category": {
            "id": "gid://shopify/TaxonomyCategory/hg-1",
            "name": "Blankets",
            "fullName": "Home > Blankets",
        },
        "priceRangeV2": {"minVariantPrice": money, "maxVariantPrice": money},
        "compareAtPriceRange": None,
        "combinedListingRole": None,
        "featuredMedia": None,
        "tags": tags if tags is not None else ["cozy"],
        "options": [
            {
                "id": f"gid://shopify/ProductOption/{number}",
                "name": "Size",
                "position": 1,
                "optionValues": [
                    {
                        "id": f"gid://shopify/ProductOptionValue/{number}",
                        "name": "Large",
                        "hasVariants": True,
                    }
                ],
            }
        ],
        "media": media or [],
        "metafields": metafields or [],
        "resourcePublicationsV2": [listing()],
        "variants": found,
    }


def collection(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    products: list[int] | None = None,
    smart: bool = False,
) -> JsonObject:
    rules = {
        "appliedDisjunctively": False,
        "rules": [
            {
                "column": "TAG",
                "relation": "EQUALS",
                "condition": "cozy",
                "conditionObject": None,
            }
        ],
    }
    return {
        "id": f"gid://shopify/Collection/{number}",
        "legacyResourceId": str(number),
        "title": "Cozy",
        "handle": f"cozy-{number}",
        "descriptionHtml": "",
        "sortOrder": "MANUAL",
        "templateSuffix": None,
        "seo": {"title": None, "description": None},
        "image": None,
        "ruleSet": rules if smart else None,
        "productsCount": {"count": len(products or [])},
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "metafields": [],
        "products": [{"id": f"gid://shopify/Product/{n}"} for n in products or []],
        "resourcePublicationsV2": [listing()],
    }


def publication(number: int = 1, name: str = "Online Store") -> JsonObject:
    return {
        "id": f"gid://shopify/Publication/{number}",
        "name": name,
        "autoPublish": True,
        "supportsFuturePublishing": True,
        "catalog": {
            "__typename": "AppCatalog",
            "id": f"gid://shopify/AppCatalog/{number}",
            "title": name,
            "status": "ACTIVE",
        },
        "channels": {
            "nodes": [
                {
                    "id": f"gid://shopify/Channel/{number}",
                    "name": name,
                    "handle": "online_store",
                    "app": {"id": "gid://shopify/App/1", "title": name},
                }
            ],
            "pageInfo": {"hasNextPage": False, "endCursor": None},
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


@dataclass
class FakeCatalogShop:
    """In-memory shop; tests mutate fields to inject source behavior.
    ``child_size`` is the page size of every nested connection."""

    products: dict[str, JsonObject] = field(default_factory=dict)
    collections: dict[str, JsonObject] = field(default_factory=dict)
    publications: list[JsonObject] = field(default_factory=lambda: [publication()])
    scopes: list[str] = field(
        default_factory=lambda: ["read_products", "read_publications"]
    )
    page_size: int = 50
    child_size: int = 50
    on_follow: Callable[[FakeCatalogShop], None] | None = None
    calls: list[str] = field(default_factory=list)

    def add(self, data: JsonObject) -> None:
        kind = str(data["id"]).split("/")[3]
        store = self.products if kind == "Product" else self.collections
        store[str(data["id"])] = data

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
        if "publications(first" in query:
            self.calls.append("publications")
            return {"publications": _page(self.publications, 0, 250)}
        if "nodes(ids" in query:
            self.calls.append("by_id")
            ids = variables["ids"]
            assert isinstance(ids, list)
            return {"nodes": [self._find(str(i)) for i in ids]}  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        if "node(id" in query:
            self.calls.append("follow")
            if self.on_follow is not None:
                self.on_follow(self)
            found = self._find(str(variables["id"]))
            if found is None:
                return {"node": None}
            match = re.search(r"\{ (\w+)\(first: \d+, after: \$after", query)
            assert match is not None
            connection = as_object(found[match[1]], match[1])
            nodes = connection["all"]
            assert isinstance(nodes, list)
            start = int(str(variables["after"]))
            return {
                "node": {
                    "id": found["id"],
                    match[1]: _page(nodes, start, self.child_size),  # pyright: ignore[reportUnknownArgumentType]
                }
            }
        for name, store in (
            ("products", self.products),
            ("collections", self.collections),
        ):
            if f"{{ {name}(first" in query:
                self.calls.append(f"{name}_page")
                search = str(variables.get("search") or "")
                ordered = sorted(
                    store.values(), key=lambda n: (str(n["updatedAt"]), str(n["id"]))
                )
                matching = [self._shape(n) for n in ordered if _matches(n, search)]
                start = int(str(variables.get("after") or 0))
                return {name: _page(matching, start, self.page_size)}
        raise AssertionError(f"unrouted query: {query[:60]}")

    def _find(self, identity: str) -> JsonObject | None:
        """The shaped node with this ID: a product, collection or variant."""
        for store in (self.products, self.collections):
            if identity in store:
                return self._shape(store[identity])
        for data in self.products.values():
            for item in _objs(data["variants"]):
                if item["id"] == identity:
                    return self._shape(item)
        return None

    def _shape(self, data: JsonObject) -> JsonObject:
        """``data`` with each list of nested nodes served as a connection.
        ``all`` keeps the whole list for follow reads; real Shopify has none."""
        shaped = dict(data)
        for name in CONNECTIONS[str(data["id"]).split("/")[3]]:
            nodes = _objs(data[name])
            if name == "variants":
                nodes = [self._shape(item) for item in nodes]
            shaped[name] = {**_page(nodes, 0, self.child_size), "all": nodes}
        return shaped


def _objs(value: object) -> list[JsonObject]:
    return [as_object(item, "item") for item in as_list(value, "items")]


def _matches(data: JsonObject, search: str) -> bool:
    updated = str(data["updatedAt"])
    lower = re.search(r'updated_at:>="([^"]+)"', search)
    upper = re.search(r'updated_at:<"([^"]+)"', search)
    return (not lower or updated >= lower[1]) and (not upper or updated < upper[1])


def product_settings(root: Path) -> Settings:
    """Local settings that load ``root / "shopify_products.duckdb"``."""
    return Settings(
        credentials=ShopifyCredentials(DOMAIN, "fixture-token-not-a-secret"),
        dataset="shopify_products_raw",
        target=Target("shopify_products", "local", root, None),
    )
