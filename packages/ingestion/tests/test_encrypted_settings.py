"""Settings in an encrypted deployment have no cleartext fallback."""

import json
from pathlib import Path

import pytest
from joserfc import jwe
from joserfc.jwk import RSAKey

from analytics_ingestion.kit.dagster import require_files
from analytics_ingestion.kit.runtime import read_settings
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.settings import credentials_from_env


def _deployment(root: Path) -> dict[str, str]:
    settings = root / "sources"
    settings.mkdir()
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(settings),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
        "ANALYTICS_SOURCE_KEY_PATH": str(root / "private.pem"),
    }


def test_encrypted_workspace_refuses_cleartext_without_quoting_it(
    tmp_path: Path,
) -> None:
    env = _deployment(tmp_path)
    settings = tmp_path / "sources" / "shopify.json"
    _ = settings.write_text(
        json.dumps({"shop_domain": "example.myshopify.com", "access_token": "x" * 32})
    )
    with pytest.raises(ValueError, match=r"shopify\.json") as error:
        _ = read_settings(env, "shopify")
    assert "x" * 32 not in str(error.value)
    with pytest.raises(ConfigurationError, match=r"shopify\.json"):
        _ = credentials_from_env(env, "shopify_orders")


def test_envelope_never_becomes_a_setting_without_a_key(tmp_path: Path) -> None:
    env = _deployment(tmp_path)
    del env["ANALYTICS_SOURCE_KEY_PATH"]
    _ = (tmp_path / "sources" / "test.json").write_text('{"$jwe":"broken"}')
    with pytest.raises(ValueError, match="ANALYTICS_SOURCE_KEY_PATH"):
        _ = read_settings(env, "test")


@pytest.fixture(scope="module")
def recipient() -> RSAKey:
    return RSAKey.generate_key(3072)


def _provision(root: Path, key: RSAKey) -> dict[str, str]:
    env = _deployment(root)
    private = root / "private.pem"
    _ = private.write_bytes(key.as_pem(private=True))
    private.chmod(0o600)
    _ = (root / "sources" / "source-settings.pub").write_bytes(key.as_pem())
    return env


def _envelope(file: str, contents: dict[str, object], key: RSAKey) -> str:
    message = json.dumps({"file": file, "settings": contents})
    protected = {
        "typ": "source-settings-v1+jwe",
        "alg": "RSA-OAEP-256",
        "enc": "A256GCM",
    }
    return jwe.encrypt_compact(
        protected,
        message,
        RSAKey.import_key(key.as_pem()),
        algorithms=["RSA-OAEP-256", "A256GCM"],
    )


def test_shared_shopify_settings_are_decrypted_before_field_checks(
    tmp_path: Path, recipient: RSAKey
) -> None:
    env = _provision(tmp_path, recipient)
    data: dict[str, object] = {
        "shop_domain": "example.myshopify.com",
        "access_token": "x" * 32,
    }
    path = tmp_path / "sources" / "shopify.json"
    _ = path.write_text(json.dumps({"$jwe": _envelope(path.name, data, recipient)}))
    for source in ("shopify_orders", "shopify_products"):
        require_files(env, source, settings="shopify")
        credentials = credentials_from_env(env, source)
        assert credentials.shop_domain == data["shop_domain"]
        assert credentials.access_token == data["access_token"]
    assert "x" * 32 not in repr(credentials_from_env(env, "shopify_orders"))


def test_encrypted_connection_is_bound_to_its_filename(
    tmp_path: Path, recipient: RSAKey
) -> None:
    env = _provision(tmp_path, recipient)
    data: dict[str, object] = {
        "service_account": {"private_key": "fixture-only", "project_id": "sample"}
    }
    name = "bigquery_vendor.json"
    blob = json.dumps({"$jwe": _envelope(name, data, recipient)})
    _ = (tmp_path / "sources" / name).write_text(blob)
    assert read_settings(env, "bigquery_vendor") == data
    _ = (tmp_path / "sources" / "bigquery_elsewhere.json").write_text(blob)
    with pytest.raises(ValueError, match="bigquery_elsewhere.json") as error:
        _ = read_settings(env, "bigquery_elsewhere")
    assert "fixture-only" not in str(error.value)


def test_damaged_file_stops_activation_before_a_load(
    tmp_path: Path, recipient: RSAKey
) -> None:
    env = _provision(tmp_path, recipient)
    compact = _envelope("klaviyo.json", {"api_key": "private-fixture"}, recipient)
    parts = compact.split(".")
    parts[3] = ("A" if parts[3][0] != "A" else "B") + parts[3][1:]
    _ = (tmp_path / "sources" / "klaviyo.json").write_text(
        json.dumps({"$jwe": ".".join(parts)})
    )
    with pytest.raises(ValueError, match="klaviyo.json") as error:
        require_files(env, "klaviyo")
    assert "private-fixture" not in str(error.value)
    assert parts[3] not in str(error.value)


def test_wrong_unavailable_and_shared_private_keys_are_refused(
    tmp_path: Path, recipient: RSAKey
) -> None:
    env = _provision(tmp_path, recipient)
    data = _envelope("fixture.json", {"token": "fixture"}, recipient)
    _ = (tmp_path / "sources" / "fixture.json").write_text(json.dumps({"$jwe": data}))
    private = tmp_path / "private.pem"
    for mode in (0o640, 0o644):
        private.chmod(mode)
        with pytest.raises(ValueError, match="ANALYTICS_SOURCE_KEY_PATH"):
            _ = read_settings(env, "fixture")
    private.chmod(0o600)
    _ = private.write_bytes(RSAKey.generate_key(3072).as_pem(private=True))
    with pytest.raises(ValueError, match="must match"):
        _ = read_settings(env, "fixture")
    private.unlink()
    with pytest.raises(ValueError, match="ANALYTICS_SOURCE_KEY_PATH"):
        _ = read_settings(env, "fixture")
    del env["ANALYTICS_SOURCE_KEY_PATH"]
    with pytest.raises(ValueError, match="ANALYTICS_SOURCE_KEY_PATH"):
        _ = read_settings(env, "fixture")


def test_never_downgrades_a_prepared_directory_to_direct_json(tmp_path: Path) -> None:
    env = _deployment(tmp_path)
    del env["ANALYTICS_SOURCE_KEY_PATH"]
    folder = tmp_path / "sources"
    _ = (folder / "source-settings.pub").write_text("configured")
    _ = (folder / "legacy.json").write_text('{"token":"should-stay-private"}')
    with pytest.raises(ValueError, match="ANALYTICS_SOURCE_KEY_PATH") as error:
        require_files(env, "legacy")
    assert "should-stay-private" not in str(error.value)


def test_other_profiles_and_extra_unencrypted_fields_are_refused(
    tmp_path: Path, recipient: RSAKey
) -> None:
    env = _provision(tmp_path, recipient)
    file = tmp_path / "sources" / "fixture.json"
    data = json.dumps({"file": file.name, "settings": {"token": "synthetic"}})
    other = jwe.encrypt_compact(
        {"alg": "RSA-OAEP-256", "enc": "A256GCM", "typ": "other"},
        data,
        RSAKey.import_key(recipient.as_pem()),
        algorithms=["RSA-OAEP-256", "A256GCM"],
    )
    _ = file.write_text(json.dumps({"$jwe": other}))
    with pytest.raises(ValueError, match="cannot authenticate"):
        _ = read_settings(env, "fixture")
    compact = _envelope(file.name, {"token": "synthetic"}, recipient)
    _ = file.write_text(json.dumps({"$jwe": compact, "extra": "private-fixture"}))
    with pytest.raises(ValueError, match="encrypted settings required") as error:
        _ = read_settings(env, "fixture")
    assert "private-fixture" not in str(error.value)
