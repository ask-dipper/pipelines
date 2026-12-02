"""The four Meta Ads sources partition the 24 tables cleanly and share the
connector, settings file, and API budget."""

from datetime import timedelta

from analytics_ingestion.meta_ads.fields import (
    BREAKDOWNS_SOURCE,
    HOURLY_SOURCE,
    INSIGHTS_SOURCE,
    OBJECTS_SOURCE,
    SOURCE_NESTED_TABLES,
)
from analytics_ingestion.meta_ads.source import (
    META_ADS_BREAKDOWNS,
    META_ADS_HOURLY,
    META_ADS_INSIGHTS,
    META_ADS_OBJECTS,
)
from analytics_ingestion.meta_ads.source_declaration import SETTINGS, SOURCES

EXPECTED_TABLES: dict[str, set[str]] = {
    OBJECTS_SOURCE: {
        "ad_accounts",
        "campaigns",
        "ad_sets",
        "ads",
        "campaign_ids",
        "ad_set_ids",
        "ad_ids",
        "ad_creatives",
        "ad_images",
        "ad_videos",
    },
    INSIGHTS_SOURCE: {
        "ad_insights",
        "ad_insights__actions",
        "ad_insights__action_values",
        "ad_insights__cost_per_action_type",
    },
    BREAKDOWNS_SOURCE: {
        "ad_insights_age_gender",
        "ad_insights_age_gender__actions",
        "ad_insights_age_gender__action_values",
        "ad_insights_placement",
        "ad_insights_placement__actions",
        "ad_insights_placement__action_values",
        "ad_insights_device",
        "ad_insights_device__actions",
        "ad_insights_device__action_values",
    },
    HOURLY_SOURCE: {
        "ad_insights_hourly",
    },
}

WINDOWED_SOURCES = {
    OBJECTS_SOURCE: META_ADS_OBJECTS,
    INSIGHTS_SOURCE: META_ADS_INSIGHTS,
    BREAKDOWNS_SOURCE: META_ADS_BREAKDOWNS,
    HOURLY_SOURCE: META_ADS_HOURLY,
}


def test_four_sources_are_pairwise_disjoint_and_cover_all_24_tables() -> None:
    by_source = {
        name: {table.name for table in source.tables} | set(SOURCE_NESTED_TABLES[name])
        for name, source in WINDOWED_SOURCES.items()
    }
    assert by_source == EXPECTED_TABLES

    seen: set[str] = set()
    for name, tables in by_source.items():
        overlap = seen & tables
        assert not overlap, f"{name} overlaps with earlier sources: {overlap}"
        seen |= tables

    expected_union = {t for tables in EXPECTED_TABLES.values() for t in tables}
    assert len(expected_union) == 24
    assert seen == expected_union

    for decl in SOURCES:
        assert decl.declared_columns is not None
        assert set(decl.declared_columns()) == EXPECTED_TABLES[decl.name]


def test_source_declarations_share_connector_settings_and_budget() -> None:
    by_name = {decl.name: decl for decl in SOURCES}
    assert set(by_name) == set(EXPECTED_TABLES)

    expected_pacing = {
        OBJECTS_SOURCE: (1, 14),
        INSIGHTS_SOURCE: (7, 7),
        BREAKDOWNS_SOURCE: (7, 2),
        HOURLY_SOURCE: (1, 2),
    }
    for name, (rerun_days, days_per_run) in expected_pacing.items():
        decl = by_name[name]
        assert decl.connector == "meta_ads"
        assert decl.settings is SETTINGS
        assert decl.api_budget == "meta-ads"
        assert decl.rerun_days == rerun_days
        assert decl.days_per_run == days_per_run
        assert decl.max_runtime == timedelta(hours=2)


def test_the_manifest_windows_objects_on_updated_time_and_insights_on_days() -> None:
    obj_fields = {table.name: table.window_field for table in META_ADS_OBJECTS.tables}
    assert obj_fields["ad_accounts"] is None
    assert {obj_fields[n] for n in ("campaigns", "ad_sets", "ads")} == {"updated_time"}
    assert META_ADS_OBJECTS.table("ad_videos").parent == "ad_creatives"
    assert META_ADS_OBJECTS.table("ad_creatives").parent == "ads"
    assert META_ADS_HOURLY.table("ad_insights_hourly").window_field == "date_start"
    assert META_ADS_BREAKDOWNS.table("ad_insights_device").primary_key == (
        "ad_id",
        "date_start",
        "device_platform",
    )
