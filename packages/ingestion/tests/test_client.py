"""client.yaml decides which sources register; its errors name the file."""

from pathlib import Path

import pytest

from analytics_ingestion.client import ConfigError, not_listed
from analytics_ingestion.definitions import defs
from analytics_ingestion.defs.sources import defs as orders
from tests.client_files import write_client
from tests.source_environment import write_settings


def test_only_listed_sources_register(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loop = """\
        sources:
          loop_returns:
            shop_id: gid://shopify/Shop/1
            history_start: 2026-01-01
        """
    _ = write_client(monkeypatch, tmp_path, loop)
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)
    loaded = defs()
    assert {job.name for job in loaded.jobs or []} == {
        "loop_returns_load",
        "raw_columns_add",
        "raw_migrations_run",
        "source_table_drop",
        "google_sheets_tabs",
        "raw_look",
        "scaffold_check",
        "source_drop",
        "source_history_trim",
    }
    assert list(loaded.schedules or []) == []
    assert {sensor.name for sensor in loaded.sensors or []} == {
        "raw_columns_after_upgrade",
        "raw_migrations_after_upgrade",
    }


def test_non_migrated_source_registers_no_migration_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    klaviyo = """\
        sources:
          klaviyo:
            history_start: 2026-01-01
        """
    _ = write_client(monkeypatch, tmp_path, klaviyo)
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)
    loaded = defs()
    assert "raw_migrations_run" not in {job.name for job in loaded.jobs or []}
    assert "raw_migrations_after_upgrade" not in {
        sensor.name for sensor in loaded.sensors or []
    }


def test_no_listed_source_leaves_the_jobs_that_load_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Maintenance job definitions stay even without any configured source."""
    _ = write_client(monkeypatch, tmp_path)
    assert {job.name for job in defs().jobs or []} == {
        "source_table_drop",
        "google_sheets_tabs",
        "raw_look",
        "scaffold_check",
        "source_drop",
        "source_history_trim",
    }


def test_invalid_configuration_names_the_file_and_field(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = write_client(
        monkeypatch, tmp_path, "sources:\n  shopify_orders:\n    history_start: soon\n"
    )
    field = "sources.shopify_orders.history_start"
    with pytest.raises(ConfigError, match=field) as error:
        _ = orders()
    assert str(path) in str(error.value)


def test_the_mounted_file_is_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANALYTICS_CLIENT_CONFIG", raising=False)
    assert not_listed("loop_returns") == (
        "/etc/analytics/client.yaml: sources.loop_returns is not listed"
    )
