"""A run that finds nothing still creates every declared table, empty, so
staging can read an account that has no rows for one of them."""

from pathlib import Path

import pytest

from analytics_ingestion.google_ads.source import ENTITIES, REPORTS, load_google_ads
from analytics_ingestion.meta_ads.source import DESCRIPTIONS
from analytics_ingestion.tiktok_ads.source import ENTITY_FIELDS, load_tiktok_ads
from tests import test_google_ads as google
from tests import test_meta_ads as meta
from tests import test_tiktok_ads as tiktok
from tests.duckdb_reads import raw_count, raw_rows


def tables(database: Path, schema: str) -> dict[str, int]:
    """Row counts of the source's own tables."""
    names = raw_rows(
        database,
        "select table_name from information_schema.tables "
        "where table_schema = ? and not starts_with(table_name, '_dlt')",
        schema,
    )
    return {str(name): raw_count(database, f"{schema}.{name}") for (name,) in names}


def test_an_empty_tiktok_account_has_every_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report = load_tiktok_ads(
        tiktok.environment(monkeypatch, tmp_path),
        session=tiktok.TikTok(),
        now=tiktok.NOW,
    )

    assert report["campaigns_rows"] == 0
    assert tables(
        tmp_path / "state/tiktok_ads/local/tiktok_ads.duckdb", "raw_tiktok_ads"
    ) == dict.fromkeys([*ENTITY_FIELDS, "ad_daily_report"], 0)


def test_an_empty_google_ads_account_has_every_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = load_google_ads(
        google.environment(monkeypatch, tmp_path),
        session=google.GoogleAds(),
        credentials=google.token(),
        now=google.NOW,
    )

    assert tables(
        tmp_path / "state/google_ads/local/google_ads.duckdb", "raw_google_ads"
    ) == dict.fromkeys([*ENTITIES, *REPORTS], 0)


def test_an_empty_meta_ad_account_has_every_table(tmp_path: Path) -> None:
    """The action tables are nested, so dlt would create each only when an
    insights row first carries that kind of action."""
    _ = meta.load(tmp_path, meta.Meta({}))

    found = tables(tmp_path / "state/meta_ads/local/meta_ads.duckdb", "raw_meta_ads")

    assert found == dict.fromkeys(DESCRIPTIONS, 0) | {"ad_accounts": 1}
