import json
from pathlib import Path
from typing import cast

import pytest

from analytics_client_config.ducklake_storage import (
    DATA_PATH,
    SETTINGS_FIELDS,
    SETTINGS_PATH,
    URL_STYLE,
    Bucket,
    read_settings,
    storage_location,
)


def test_storage_contract(tmp_path: Path) -> None:
    record = cast(
        dict[str, object],
        json.loads(
            (Path(__file__).parent / "fixtures/ducklake_storage.json").read_text()
        ),
    )
    assert record["location_env"] == DATA_PATH
    assert record["settings_file_env"] == SETTINGS_PATH
    assert record["settings_fields"] == list(SETTINGS_FIELDS)
    assert record["url_style"] == URL_STYLE
    # scripts/test_lake_contract.py holds settings_host_file_env to the Compose
    # file, which this package's check cannot see. Nothing else may be listed.
    assert set(record) == {
        "location_env",
        "settings_file_env",
        "settings_host_file_env",
        "settings_fields",
        "url_style",
    }
    uri = "s3://synthetic/tenant/data/"
    assert storage_location({DATA_PATH: str(tmp_path)}) == tmp_path
    assert storage_location(
        {DATA_PATH: uri, SETTINGS_PATH: str(tmp_path / "key")}
    ) == Bucket(uri, tmp_path / "key")


@pytest.mark.parametrize(
    "uri",
    [
        "s3://bucket",
        "s3://bucket/",
        "s3://bucket/a",
        "s3://user:SECRET@bucket/a/",
        "s3://bucket/../",
        "s3://bucket/a//",
        "s3://bucket/a/?SECRET",
        "https://bucket/a/",
    ],
)
def test_invalid_location_is_redacted(uri: str) -> None:
    with pytest.raises(ValueError, match=DATA_PATH) as error:
        _ = storage_location({DATA_PATH: uri})
    assert "SECRET" not in str(error.value)


@pytest.mark.parametrize(
    ("key", "bad"),
    [
        ("endpoint_url", "http://provider.example"),
        ("endpoint_url", "https://user:SECRET@host"),
        ("endpoint_url", "https://host/?SECRET"),
        ("region", "'SECRET"),
        ("access_key_id", "'SECRET"),
        ("secret_access_key", "'SECRET"),
    ],
)
def test_errors_omit_credentials(tmp_path: Path, key: str, bad: str) -> None:
    path = tmp_path / "settings"
    settings = {
        "endpoint_url": "https://storage.example",
        "region": "region",
        "access_key_id": "sentinel-user",
        "secret_access_key": "sentinel-key",
    }
    _ = path.write_text(json.dumps(settings | {key: bad}))
    with pytest.raises(ValueError, match=key) as error:
        _ = read_settings(Bucket("s3://bucket/a/", path))
    assert "SECRET" not in str(error.value)
    assert "sentinel" not in str(error.value)
