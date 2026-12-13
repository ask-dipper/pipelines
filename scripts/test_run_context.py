"""Run containers inherit the resolved code-location configuration."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import cast

from run_context import add_run_contexts, mapping, string


def fixture() -> dict[str, object]:
    return {
        "name": "analytics-test",
        "services": {
            "location": {
                "environment": {
                    "DATASET": "isolated",
                    "APPROVED_FIELDS": '["quoted", "a$b"]',
                    "CREDENTIALS_PATH": "/run/secrets/key",
                    "DAGSTER_CURRENT_IMAGE": "example:release",
                    "DAGSTER_POSTGRES_PASSWORD": "not-in-context",
                },
                "volumes": [
                    {
                        "type": "bind",
                        "source": "/host/key",
                        "target": "/run/secrets/key",
                        "read_only": True,
                    },
                    {"type": "volume", "source": "state", "target": "/state"},
                ],
            }
        },
        "volumes": {"state": {"name": "analytics-test_state"}},
    }


def render_command(
    config: dict[str, object], *args: str
) -> tuple[int, dict[str, object]]:
    result, rendered = invoke(config, args or ("up",))
    return result.returncode, rendered


def invoke(
    config: dict[str, object], args: tuple[str, ...], *, fail: bool = False
) -> tuple[subprocess.CompletedProcess[str], dict[str, object]]:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "resolved.json").write_text(json.dumps(config).replace("$", "$$"))
        if fail:
            (root / "fail").touch()
        docker = root / "docker"
        docker.write_text(
            f"#!{sys.executable}\n"
            "import pathlib, sys\n"
            "root = pathlib.Path(__file__).parent\n"
            "if (root / 'fail').exists():\n"
            "    print('synthetic-file-line', file=sys.stderr)\n"
            "    sys.exit(71)\n"
            "if '-f' not in sys.argv:\n"
            "    print((root / 'resolved.json').read_text())\n"
            "else:\n"
            "    if '--project-name' not in sys.argv: sys.exit(99)\n"
            "    project = sys.argv[sys.argv.index('--project-name') + 1]\n"
            "    assert project == 'analytics-test'\n"
            "    path = pathlib.Path(sys.argv[sys.argv.index('-f') + 1])\n"
            "    (root / 'launched.json').write_text(path.read_text())\n"
        )
        docker.chmod(0o700)
        result = subprocess.run(
            [
                sys.executable,
                str(Path(__file__).with_name("run_context.py")),
                "--env-file",
                "fixture.env",
                "--",
                *args,
            ],
            env={**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"]},
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        launched = root / "launched.json"
        return result, (
            mapping(cast(object, json.loads(launched.read_text().replace("$$", "$"))))
            if launched.exists()
            else {}
        )


class RunContextTests(unittest.TestCase):
    def test_previews_preserve_mounts_without_printing_credentials(self) -> None:
        config = fixture()
        services = mapping(config["services"])
        env = mapping(mapping(services["location"])["environment"])
        env["API_TOKEN"] = "synthetic-preview-token"
        # Compose keeps the YAML extension fields as well as resolved services.
        config["x-control"] = {"environment": dict(env)}
        config["x-python-environment"] = {
            "DAGSTER_POSTGRES_PASSWORD": "synthetic-preview-extension"
        }
        services["database"] = {
            "environment": {
                "POSTGRES_PASSWORD": "synthetic-preview-password",
                "DOCS_PASSWORD_HASH": "synthetic-preview-hash",
            }
        }
        for args in (
            ("config",),
            ("--profile", "toolkit", "config", "--format", "json"),
            ("--profile=toolkit", "convert"),
        ):
            with self.subTest(args=args):
                code, preview = render_command(config, *args)
                self.assertEqual(code, 0)
                self.assertNotIn("synthetic-preview", str(preview))
                self.assertNotIn("not-in-context", str(preview))
                self.assertIn("CREDENTIALS_PATH=/run/secrets/key", str(preview))
                self.assertIn("analytics-test_state:/state:rw", str(preview))

    def test_only_the_operation_receives_original_values(self) -> None:
        for args in (("up",), ("exec", "location", "config"), ("-p", "config", "up")):
            with self.subTest(args=args):
                code, actual = render_command(fixture(), *args)
                self.assertEqual(code, 0)
                self.assertIn("not-in-context", str(actual))
                self.assertNotIn("DAGSTER_POSTGRES_PASSWORD=", str(actual))

    def test_previews_reject_interpolation_environment_dumps(self) -> None:
        for flag in ("--environment", "--environment=true", "--variables"):
            with self.subTest(flag=flag):
                code, actual = render_command(fixture(), "config", flag)
                self.assertEqual(code, 2)
                self.assertEqual(actual, {})

    def test_never_quotes_a_compose_parse_error(self) -> None:
        result, actual = invoke(fixture(), ("config",), fail=True)
        self.assertEqual(result.returncode, 71)
        self.assertNotIn("synthetic-file-line", result.stderr + result.stdout)
        self.assertIn("Compose", result.stderr)
        self.assertEqual(actual, {})

    def test_only_ingestion_receives_the_read_only_private_key(self) -> None:
        target = "/run/secrets/source-settings-key"
        key = {
            "type": "bind",
            "source": "/host/private/key",
            "target": target,
            "read_only": True,
        }
        config: dict[str, object] = {
            "name": "analytics-test",
            "services": {
                "ingestion": {
                    "environment": {
                        "DAGSTER_CURRENT_IMAGE": "test",
                        "ANALYTICS_SOURCE_KEY_PATH": target,
                    },
                    "volumes": [key],
                },
            },
        }
        code, rendered = render_command(config)
        self.assertEqual(code, 0)
        services = mapping(rendered["services"])
        self.assertIn(
            f"/host/private/key:{target}:ro",
            str(mapping(services["ingestion"])["environment"]),
        )
        key["read_only"] = False
        with self.assertRaisesRegex(ValueError, "read-only"):
            add_run_contexts(config)
        key["read_only"] = True
        for folder in ("/host/private", "/host/private/key", "/host"):
            mapping(config["services"])["other"] = {
                "volumes": [{"source": folder, "type": "bind", "target": "/repo"}],
            }
            with self.assertRaisesRegex(ValueError, "separate") as error:
                add_run_contexts(config)
            self.assertNotIn("/host/private/key", str(error.exception))

    def test_resolved_settings_and_mounts_reach_runs(self) -> None:
        config = fixture()
        add_run_contexts(config)
        service = mapping(mapping(config["services"])["location"])
        context = cast(
            object,
            json.loads(
                string(mapping(service["environment"])["DAGSTER_CONTAINER_CONTEXT"])
            ),
        )
        self.assertEqual(
            context,
            {
                "docker": {
                    "env_vars": [
                        "DATASET=isolated",
                        'APPROVED_FIELDS=["quoted", "a$b"]',
                        "CREDENTIALS_PATH=/run/secrets/key",
                    ],
                    "container_kwargs": {
                        "labels": {"analytics/project": "analytics-test"},
                        "volumes": [
                            "/host/key:/run/secrets/key:ro",
                            "analytics-test_state:/state:rw",
                        ],
                    },
                }
            },
        )

    def test_compose_round_trip_preserves_literal_dollars(self) -> None:
        code, config = render_command(fixture())
        self.assertEqual(code, 0)
        env = mapping(mapping(mapping(config["services"])["location"])["environment"])
        self.assertEqual(env["APPROVED_FIELDS"], '["quoted", "a$b"]')
        context = mapping(
            cast(object, json.loads(string(env["DAGSTER_CONTAINER_CONTEXT"])))
        )
        self.assertEqual(
            mapping(context["docker"])["env_vars"],
            [
                "DATASET=isolated",
                'APPROVED_FIELDS=["quoted", "a$b"]',
                "CREDENTIALS_PATH=/run/secrets/key",
            ],
        )

    def test_invalid_configuration_never_invokes_up(self) -> None:
        config = fixture()
        config["volumes"] = {}
        code, launched = render_command(config)
        self.assertEqual(code, 2)
        self.assertEqual(launched, {})

    def test_missing_run_mount_fails_before_launch(self) -> None:
        config = fixture()
        config["volumes"] = {}
        with self.assertRaisesRegex(ValueError, "volume"):
            add_run_contexts(config)

    def test_unmounted_credential_path_fails_without_disclosing_values(self) -> None:
        config = fixture()
        config["services"] = {
            "location": {
                "environment": {
                    "DAGSTER_CURRENT_IMAGE": "image",
                    "CREDENTIALS_PATH": "/private/secret",
                },
            }
        }
        with self.assertRaisesRegex(ValueError, "CREDENTIALS_PATH") as error:
            add_run_contexts(config)
        self.assertNotIn("/private/secret", str(error.exception))

    def test_path_cannot_escape_its_mount(self) -> None:
        config = fixture()
        service = mapping(mapping(config["services"])["location"])
        mapping(service["environment"])["STATE_ROOT"] = "/state/../outside"
        with self.assertRaisesRegex(ValueError, "STATE_ROOT"):
            add_run_contexts(config)

    def test_only_the_data_root_can_be_a_bucket_uri(self) -> None:
        config = fixture()
        env = mapping(mapping(mapping(config["services"])["location"])["environment"])
        uri = "s3://synthetic/client/"
        env["DUCKLAKE_DATA_PATH"] = uri
        add_run_contexts(config)
        self.assertIn(uri, string(env.pop("DAGSTER_CONTAINER_CONTEXT")))
        env["DUCKLAKE_S3_SETTINGS_PATH"] = uri
        with self.assertRaisesRegex(ValueError, "requires a run-container mount"):
            add_run_contexts(config)
        del env["DUCKLAKE_S3_SETTINGS_PATH"]
        env["DUCKLAKE_DATA_PATH"] = "s3://user:sentinel@host/client/"
        with self.assertRaisesRegex(ValueError, "invalid DuckLake") as error:
            add_run_contexts(config)
        self.assertNotIn("sentinel", str(error.exception))

    def test_manual_context_is_rejected(self) -> None:
        config: dict[str, object] = {
            "services": {
                "location": {
                    "environment": {
                        "DAGSTER_CURRENT_IMAGE": "image",
                        "DAGSTER_CONTAINER_CONTEXT": "{}",
                    },
                }
            }
        }
        with self.assertRaisesRegex(ValueError, "generated"):
            add_run_contexts(config)


if __name__ == "__main__":
    unittest.main()
