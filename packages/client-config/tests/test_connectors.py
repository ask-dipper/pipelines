"""Each source's connector: the outside tool it loads from."""

from analytics_client_config import CONNECTORS, SOURCE_NAMES


def test_every_source_names_its_connector() -> None:
    assert set(CONNECTORS) == set(SOURCE_NAMES)


def test_shopify_sources_share_one_connector() -> None:
    shopify = {name for name in SOURCE_NAMES if name.startswith("shopify_")}

    assert len(shopify) > 1
    assert {CONNECTORS[name] for name in shopify} == {"shopify"}


def test_a_source_of_its_own_tool_is_its_own_connector() -> None:
    assert CONNECTORS["klaviyo"] == "klaviyo"
    assert CONNECTORS["bigquery"] == "bigquery"
