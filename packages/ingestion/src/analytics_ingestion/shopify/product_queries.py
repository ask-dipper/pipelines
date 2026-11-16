"""Exact Admin GraphQL documents for the raw product catalog source.

A root page carries the first page of each nested connection; a follow query
reads the rest by parent ID. Page sizes keep every document under Shopify's
1,000-point limit for one query. Changing a selection changes
``PRODUCT_QUERY_VERSION`` automatically.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass

from analytics_ingestion.shopify.graphql import METAFIELD_FIELDS, MONEY_V2, Nested
from analytics_ingestion.shopify.queries import API_VERSION, PAGE_INFO

PRODUCT_PAGE_SIZE = 20
COLLECTION_PAGE_SIZE = 50
PUBLICATION_PAGE_SIZE = 50
# A publication serves one channel today; more than a page fails the run.
CHANNEL_PAGE_SIZE = 10

PUBLICATION_FIELDS = "isPublished publishDate publication { id }"
# Video and Model3d declare different ``originalSource`` types, so each gets
# its own alias.
MEDIA_FIELDS = (
    "id mediaContentType status alt preview { image { url width height } } "
    "... on MediaImage { image { url width height } } "
    "... on Video { videoSource: originalSource { url } } "
    "... on ExternalVideo { originUrl } "
    "... on Model3d { modelSource: originalSource { url } }"
)
PRODUCT_FIELDS = (
    "id legacyResourceId title handle descriptionHtml vendor productType status "
    "createdAt updatedAt publishedAt templateSuffix giftCardTemplateSuffix "
    "isGiftCard hasOnlyDefaultVariant hasOutOfStockVariants "
    "hasVariantsThatRequiresComponents requiresSellingPlan tracksInventory "
    "variantsCount { count } mediaCount { count } onlineStoreUrl "
    "onlineStorePreviewUrl seo { title description } "
    "category { id name fullName } "
    f"priceRangeV2 {{ minVariantPrice {MONEY_V2} maxVariantPrice {MONEY_V2} }} "
    f"compareAtPriceRange {{ minVariantCompareAtPrice {MONEY_V2} "
    f"maxVariantCompareAtPrice {MONEY_V2} }} "
    "combinedListingRole featuredMedia { id } tags "
    "options { id name position optionValues { id name hasVariants } }"
)
VARIANT_FIELDS = (
    "id legacyResourceId title displayName sku barcode position price "
    "compareAtPrice taxable inventoryItem { id } inventoryPolicy "
    "availableForSale "
    f"requiresComponents showUnitPrice unitPrice {MONEY_V2} "
    "unitPriceMeasurement { measuredType quantityValue quantityUnit "
    "referenceValue referenceUnit } createdAt updatedAt "
    "selectedOptions { name value optionValue { id } } "
    "media(first: 1) { nodes { id } }"
)
COLLECTION_FIELDS = (
    "id legacyResourceId title handle descriptionHtml sortOrder templateSuffix "
    "seo { title description } image { url altText } "
    "ruleSet { appliedDisjunctively rules { column relation condition "
    "conditionObject { ... on CollectionRuleMetafieldCondition { "
    "metafieldDefinition { id } } } } } "
    "productsCount { count } createdAt updatedAt"
)
PUBLICATIONS = (
    "query($after: String) { publications("
    f"first: {PUBLICATION_PAGE_SIZE}, after: $after) {{ nodes {{ "
    "id name autoPublish supportsFuturePublishing "
    "catalog { __typename id title status } "
    f"channels(first: {CHANNEL_PAGE_SIZE}) {{ nodes {{ id name handle "
    f"app {{ id title }} }} {PAGE_INFO} }} }} {PAGE_INFO} }} }}"
)


@dataclass(frozen=True)
class Entity:
    """One root connection of the catalog and how to read it whole."""

    connection: str
    # The GraphQL type, as in its global IDs.
    kind: str
    fields: str
    page_size: int
    nested: Mapping[str, Nested]

    @property
    def fragment(self) -> str:
        return " ".join(
            [self.fields, *(child.select(key) for key, child in self.nested.items())]
        )

    @property
    def page_query(self) -> str:
        return (
            f"query($search: String, $after: String) {{ {self.connection}("
            f"first: {self.page_size}, after: $after, query: $search, "
            f"sortKey: UPDATED_AT) {{ nodes {{ {self.fragment} }} {PAGE_INFO} }} }}"
        )

    @property
    def ids_query(self) -> str:
        return (
            f"query($ids: [ID!]!) {{ nodes(ids: $ids) {{ ... on {self.kind} "
            f"{{ {self.fragment} }} }} }}"
        )


_PUBLICATIONS = Nested(PUBLICATION_FIELDS, 25, 100, "onlyPublished: false")
PRODUCTS = Entity(
    "products",
    "Product",
    PRODUCT_FIELDS,
    PRODUCT_PAGE_SIZE,
    {
        "media": Nested(MEDIA_FIELDS, 10, 50),
        "metafields": Nested(METAFIELD_FIELDS, 40, 100),
        "resourcePublicationsV2": _PUBLICATIONS,
        "variants": Nested(
            VARIANT_FIELDS,
            10,
            50,
            nested={"metafields": Nested(METAFIELD_FIELDS, 5, 50)},
        ),
    },
)
COLLECTIONS = Entity(
    "collections",
    "Collection",
    COLLECTION_FIELDS,
    COLLECTION_PAGE_SIZE,
    {
        "metafields": Nested(METAFIELD_FIELDS, 10, 100),
        "products": Nested("id", 100, 250),
        "resourcePublicationsV2": _PUBLICATIONS,
    },
)
# The GraphQL type that owns a nested connection, by its name under an entity.
NESTED_KINDS = {"variants": "ProductVariant"}


def query_version() -> str:
    material = "|".join(
        [API_VERSION, PRODUCTS.page_query, COLLECTIONS.page_query, PUBLICATIONS]
    )
    return hashlib.sha256(material.encode()).hexdigest()[:12]


PRODUCT_QUERY_VERSION = query_version()
