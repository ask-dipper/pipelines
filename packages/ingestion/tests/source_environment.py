"""One environment every source loads from: all settings files and a client.yaml
that lists every source.

Per-source tests take what they need from it and override a settings file or the
client body. The contract test in ``test_source_contract.py`` loads all of it.
"""

import json
from collections.abc import Mapping
from pathlib import Path

import pytest
from analytics_client_config import FASTEST, LANES
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from tests.client_files import write_client

# Values the per-source tests assert against.
PROPERTY = "123456"
CUSTOMER = "1234567890"
ADVERTISER = "7000000000000000001"
TIKTOK_TOKEN = "fixture-token"
ACCOUNT = "act_1234"
SID = "IRfixtureSID"
KLAVIYO_KEY = "pk_fixture"
KLAVIYO_CONVERSION = "PO1"
ROSTER_TOKEN = "fixture-roster-token"
OKENDO_USER = "123e4567-e89b-12d3-a456-426614174000"
OKENDO_KEY = "okendo-fixture-key-not-a-secret"
LOOP_KEY = "loop-fixture-key-not-a-secret"
FAIRING_KEY = "fairing-fixture-key"
POSTSCRIPT_KEY = "sk_postscript_fixture_key"
RIVO_KEY = "rivo-fixture-key-not-a-secret"
VERACORE_HOST = "rhu000.veracore.com"
# The fixture client's connection of each source that takes named
# connections; a client names its own.
VERACORE_CONNECTION = "oms"
SHEETS_CONNECTION = "catalog"
GORGIAS_DOMAIN = "fixture.gorgias.com"
GORGIAS_EMAIL = "api@example.com"
GORGIAS_KEY = "gorgias-fixture-key-not-a-secret"
NORTHBEAM_KEY = "northbeam-fixture-key-not-a-secret"
NORTHBEAM_CLIENT = "northbeam-fixture-client"

SERVICE_ACCOUNT: dict[str, object] = {"type": "service_account"}
# A key made for the tests, so no key is checked in.
SNOWFLAKE_KEY = (
    rsa.generate_private_key(public_exponent=65537, key_size=2048)
    .private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    .decode()
)

# Each settings file by its name under ANALYTICS_SOURCE_SECRETS_ROOT, without
# the .json suffix.
SETTINGS: dict[str, dict[str, object]] = {
    "fairing": {"api_key": FAIRING_KEY},
    "postscript": {"api_key": POSTSCRIPT_KEY},
    "rivo": {"api_key": RIVO_KEY},
    "ga4": {"property_id": PROPERTY, "service_account": {"type": "x"}},
    "google_ads": {
        "customer_id": CUSTOMER,
        "service_account": SERVICE_ACCOUNT,
    },
    "google_search_console": {
        "site_url": "sc-domain:example.com",
        "service_account": SERVICE_ACCOUNT,
    },
    f"google_sheets_{SHEETS_CONNECTION}": {"service_account": SERVICE_ACCOUNT},
    "gorgias": {
        "domain": GORGIAS_DOMAIN,
        "email": GORGIAS_EMAIL,
        "api_key": GORGIAS_KEY,
    },
    "impact_radius": {
        "account_sid": SID,
        "auth_token": "token",
        "campaign_id": "1234",
    },
    "klaviyo": {"api_key": KLAVIYO_KEY, "conversion_metric_id": KLAVIYO_CONVERSION},
    "loop_returns": {"api_key": LOOP_KEY},
    "meta_ads": {"access_token": "secret-token", "ad_account_id": ACCOUNT},
    "northbeam": {"api_key": NORTHBEAM_KEY, "client_id": NORTHBEAM_CLIENT},
    "okendo": {"user_id": OKENDO_USER, "api_key": OKENDO_KEY},
    "roster": {"api_token": ROSTER_TOKEN},
    "shopify": {
        "shop_domain": "fixture.myshopify.com",
        "access_token": "fixture-token-not-a-secret",
    },
    "tiktok_ads": {"access_token": TIKTOK_TOKEN, "advertiser_id": ADVERTISER},
    "bigquery_goodday": {"service_account": SERVICE_ACCOUNT},
    "snowflake_heap": {
        "account": "myorg-vendor",
        "user": "LOADER",
        "role": "HEAP_READER",
        "private_key": SNOWFLAKE_KEY,
    },
    f"veracore_{VERACORE_CONNECTION}": {
        "host": VERACORE_HOST,
        "username": "fixture-user",
        "password": "fixture-password",
        "system_id": "FIXOMS",
    },
}


# client.yaml's sources: every source the ingestion code location knows, each
# with the schedule its lane offers.
SOURCES: dict[str, object] = {
    "shopify_orders": {
        "history_start": "2026-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_orders"]]},
    },
    "shopify_customers": {
        "history_start": "2026-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_customers"]]},
    },
    "shopify_products": {"schedule": {"refresh": FASTEST[LANES["shopify_products"]]}},
    "shopify_inventory": {"schedule": {"refresh": FASTEST[LANES["shopify_inventory"]]}},
    "shopify_sessions": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_sessions"]]},
    },
    "shopify_landing_pages": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_landing_pages"]]},
    },
    "shopify_inventory_history": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_inventory_history"]]},
    },
    "shopify_costs": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_costs"]]},
    },
    "shopify_gift_cards": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_gift_cards"]]},
    },
    "shopify_store_credit_summaries": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_store_credit_summaries"]]},
    },
    "shopify_store_credit_transactions": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_store_credit_transactions"]]},
    },
    "shopify_subscriptions": {
        "history_start": "2025-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_subscriptions"]]},
    },
    "shopify_discounts": {
        "history_start": "2026-01-01",
        "schedule": {"refresh": FASTEST[LANES["shopify_discounts"]]},
    },
    "loop_returns": {
        "shop_id": "gid://shopify/Shop/1",
        "history_start": "2026-01-01",
        "schedule": {"refresh": FASTEST[LANES["loop_returns"]]},
    },
    "bigquery": {
        "goodday": {
            "project": "source-project",
            "dataset": "merchant_fixture",
            "billing_project": "billing-project",
            "location": "US",
            "history_start": "2026-01-01",
            "schedule": {"refresh": FASTEST[LANES["bigquery"]]},
            "tables": {
                "inventory_by_item": None,
                "items": {"window_column": "updated_at", "primary_key": ["id"]},
            },
        }
    },
    "snowflake": {
        "heap": {
            "database": "HEAP_SHARE",
            "schema": "main",
            "warehouse": "LOADING",
            "history_start": "2026-01-01",
            "schedule": {"refresh": FASTEST[LANES["snowflake"]]},
            "tables": {
                "users": None,
                "all_events": {"window_column": "time", "primary_key": ["event_id"]},
            },
        }
    },
    "fairing": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["fairing"]]},
    },
    "postscript": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["postscript"]]},
    },
    "rivo": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["rivo"]]},
    },
    "ga4": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["ga4"]]},
    },
    "google_ads": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["google_ads"]]},
    },
    "google_search_console": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["google_search_console"]]},
    },
    "google_sheets": {
        SHEETS_CONNECTION: {
            "schedule": {"refresh": FASTEST[LANES["google_sheets"]]},
            "tables": {
                "products": {"spreadsheet_id": "fixture-spreadsheet", "tab_id": 0}
            },
        }
    },
    "gorgias": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["gorgias"]]},
    },
    "northbeam": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["northbeam"]]},
    },
    "impact_radius": {
        "history_start": "2026-01-01",
        "schedule": {"refresh": FASTEST[LANES["impact_radius"]]},
    },
    "klaviyo": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["klaviyo"]]},
    },
    "meta_ads_objects": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["meta_ads_objects"]]},
    },
    "meta_ads_insights": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["meta_ads_insights"]]},
    },
    "meta_ads_breakdowns": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["meta_ads_breakdowns"]]},
    },
    "meta_ads_hourly": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["meta_ads_hourly"]]},
    },
    "roster": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["roster"]]},
    },
    "okendo": {"schedule": {"refresh": FASTEST[LANES["okendo"]]}},
    "tiktok_ads": {
        "history_start": "2026-11-01",
        "schedule": {"refresh": FASTEST[LANES["tiktok_ads"]]},
    },
    "veracore": {
        VERACORE_CONNECTION: {
            "history_start": "2026-11-01",
            "schedule": {"refresh": FASTEST[LANES["veracore"]]},
        }
    },
}


def write_settings(
    root: Path, settings: Mapping[str, Mapping[str, object]] | None = None
) -> dict[str, str]:
    """Write every settings file, those in ``settings`` replacing the default,
    and return the local environment that reads them."""
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    for name, content in {**SETTINGS, **(settings or {})}.items():
        (folder / f"{name}.json").write_text(json.dumps(content))
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
        "DUCKDB_PATH": str(root / "warehouse.duckdb"),
    }


def write_environment(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    body: str | None = None,
    settings: Mapping[str, Mapping[str, object]] | None = None,
    zone: str = "UTC",
    unlisted: tuple[str, ...] = (),
) -> dict[str, str]:
    """Write the settings files and a client.yaml, select it, and return the
    environment. ``body`` replaces the client's sources; ``unlisted`` drops
    sources from the full listing."""
    env = write_settings(root, settings)
    if body is None:
        listed = {k: v for k, v in SOURCES.items() if k not in unlisted}
        body = "sources: " + json.dumps(listed) + "\n"
    config = write_client(monkeypatch, root, body, zone)
    return {**env, "ANALYTICS_CLIENT_CONFIG": str(config)}
