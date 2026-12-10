from datetime import time

import pytest
import yaml
from jsonschema import Draft202012Validator, ValidationError, validate

from analytics_client_config import (
    DEFAULT_REGISTRY,
    WEEKLY_AUDIT_SOURCES,
    Audit,
    Audits,
    ClientConfig,
    ConfigError,
    allowed_audit_slots,
    parse,
)
from analytics_client_config.sources import klaviyo, shopify


def _wrap(section: str, key: str, body: dict[str, object]) -> str:
    return yaml.safe_dump(
        {
            "version": 1,
            "client": "sample-brand",
            "reporting_time_zone": "America/New_York",
            "warehouse": "ducklake",
            section: {key: body},
        },
        sort_keys=False,
    )


def _both_accept(
    section: str, key: str, body: dict[str, object], *, block: str | None = None
) -> ClientConfig:
    block_key = block or f"{section}.{key}"
    validate(body, DEFAULT_REGISTRY.blocks[block_key], cls=Draft202012Validator)
    return parse(_wrap(section, key, body))


def _both_reject(
    section: str, key: str, body: dict[str, object], *, block: str | None = None
) -> None:
    block_key = block or f"{section}.{key}"
    with pytest.raises(ValidationError):
        validate(body, DEFAULT_REGISTRY.blocks[block_key], cls=Draft202012Validator)
    with pytest.raises(ConfigError):
        parse(_wrap(section, key, body))


def _windowed_schedule(schedule: dict[str, object]) -> dict[str, object]:
    return {"history_start": "2024-01-01", "schedule": schedule}


def test_allowed_audit_slots_and_weekly_audit_sources() -> None:
    assert isinstance(WEEKLY_AUDIT_SOURCES, frozenset)
    assert set(WEEKLY_AUDIT_SOURCES) == {
        "bigquery",
        "impact_radius",
        "klaviyo",
        "meta_ads_breakdowns",
        "meta_ads_objects",
        "northbeam",
        "postscript",
        "rivo",
        "shopify_customers",
        "shopify_discounts",
        "shopify_orders",
    }
    assert allowed_audit_slots("hourly", windowed=True) == ("daily",)
    assert allowed_audit_slots("sub_hourly", windowed=True) == ("daily",)
    assert allowed_audit_slots("daily", windowed=True) == ()
    assert allowed_audit_slots("daily", windowed=True, weekly_audit=True) == ("weekly",)
    assert allowed_audit_slots("hourly", windowed=True, weekly_audit=True) == (
        "daily",
        "weekly",
    )
    assert allowed_audit_slots("hourly", windowed=False) == ()
    assert allowed_audit_slots("hourly", windowed=False, weekly_audit=True) == ()


def test_valid_daily_and_weekly_audit_times() -> None:
    cfg = _both_accept(
        "sources",
        "shopify_orders",
        _windowed_schedule(
            {"refresh": "every_5_minutes", "audits": {"daily": {"at": "04:30"}}}
        ),
    )
    orders = cfg.sources.get(shopify.ORDERS)
    assert orders is not None and orders.schedule is not None
    assert orders.schedule.audits == Audits(daily=Audit(at=time(4, 30)))

    klaviyo_cfg = _both_accept(
        "sources",
        "klaviyo",
        _windowed_schedule({"refresh": "daily", "audits": {"weekly": {"at": "02:15"}}}),
    )
    parsed_klaviyo = klaviyo_cfg.sources.get(klaviyo.SOURCE)
    assert parsed_klaviyo is not None and parsed_klaviyo.schedule is not None
    assert parsed_klaviyo.schedule.audits == Audits(weekly=Audit(at=time(2, 15)))

    customers_cfg = _both_accept(
        "sources",
        "shopify_customers",
        _windowed_schedule({"refresh": "hourly", "audits": {"daily": {"at": "04:30"}}}),
    )
    customers = customers_cfg.sources.get(shopify.CUSTOMERS)
    assert customers is not None and customers.schedule is not None
    assert customers.schedule.audits == Audits(daily=Audit(at=time(4, 30)))


@pytest.mark.parametrize(
    ("source", "schedule"),
    [
        ("shopify_orders", {"refresh": "hourly", "audits": {}}),
        ("shopify_orders", {"refresh": "hourly", "audits": {"daily": {}}}),
        ("shopify_orders", {"refresh": "daily", "audits": {}}),
        ("klaviyo", {"refresh": "daily", "audits": {"weekly": {}}}),
    ],
)
def test_empty_audit_mappings_are_accepted(
    source: str, schedule: dict[str, object]
) -> None:
    _both_accept("sources", source, _windowed_schedule(schedule))


@pytest.mark.parametrize(
    ("section", "key", "block", "body"),
    [
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "daily", "audits": {"daily": {"at": "04:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "weekly", "audits": {"daily": {"at": "04:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_sessions",
            "sources.shopify_sessions",
            _windowed_schedule(
                {"refresh": "hourly", "audits": {"weekly": {"at": "02:00"}}}
            ),
        ),
        (
            "sources",
            "klaviyo",
            "sources.klaviyo",
            _windowed_schedule(
                {"refresh": "daily", "audits": {"daily": {"at": "04:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_customers",
            "sources.shopify_customers",
            _windowed_schedule(
                {"refresh": "daily", "audits": {"daily": {"at": "04:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_inventory",
            "sources.shopify_inventory",
            {"schedule": {"refresh": "hourly", "audits": {"daily": {"at": "04:00"}}}},
        ),
        (
            "sources",
            "okendo",
            "sources.okendo",
            {"schedule": {"refresh": "daily", "audits": {"daily": {"at": "04:00"}}}},
        ),
        (
            "pipes",
            "helpdesk",
            "pipes.<pipe>",
            {"schedule": {"refresh": "hourly", "audits": {"daily": {"at": "04:00"}}}},
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule({"refresh": "hourly", "audits": None}),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule({"refresh": "hourly", "audits": {"daily": None}}),
        ),
        (
            "sources",
            "klaviyo",
            "sources.klaviyo",
            _windowed_schedule({"refresh": "daily", "audits": {"weekly": None}}),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "hourly", "audits": {"daily": {"at": "25:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "hourly", "audits": {"daily": {"at": "4:00"}}}
            ),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "hourly", "audits": {"daily": {"at": "04:00", "extra": 1}}}
            ),
        ),
        (
            "sources",
            "shopify_orders",
            "sources.shopify_orders",
            _windowed_schedule(
                {"refresh": "hourly", "audits": {"hourly": {"at": "04:00"}}}
            ),
        ),
    ],
)
def test_invalid_audit_configurations_are_rejected(
    section: str,
    key: str,
    block: str,
    body: dict[str, object],
) -> None:
    _both_reject(section, key, body, block=block)
