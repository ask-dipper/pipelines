"""Check the deployment environment file before anything reaches Compose."""

import os
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from platform_env import check

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / "deploy/compose/.env.local.example"
DEVELOPMENT = LOCAL.with_name(".env.development.example")


class PlatformEnvTests(unittest.TestCase):
    def setUp(self) -> None:
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.file = self.root / "client settings"
        self.file.write_text("FIXTURE=synthetic-marker\n")
        self.file.chmod(0o600)
        self.invoked = self.root / "invoked"
        docker = self.root / "docker"
        docker.write_text('#!/bin/sh\ntouch "$SEEN"\nexit 78\n')
        docker.chmod(0o700)

    def run_config(self, target: str, file: Path, *, allowed: bool) -> None:
        self.invoked.unlink(missing_ok=True)
        result = subprocess.run(
            [str(ROOT / "scripts/platform"), target, "config", "--quiet"],
            env={
                "PATH": str(self.root) + os.pathsep + os.environ["PATH"],
                "SEEN": str(self.invoked),
                "ANALYTICS_ENV_FILE": str(file),
            },
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertNotIn("synthetic-marker", result.stdout + result.stderr)
        self.assertEqual(self.invoked.exists(), allowed, result.stderr)
        self.assertEqual(result.returncode, 78 if allowed else 2, result.stderr)
        if not allowed:
            self.assertIn("environment file", result.stderr)

    def test_regular_owner_only(self) -> None:
        for mode in (0o400, 0o600):
            self.file.chmod(mode)
            for target in ("local", "development"):
                self.run_config(target, self.file, allowed=True)

    def test_exposed_or_unreadable(self) -> None:
        for mode in (0o640, 0o604, 0o666, 0o700, 0o200):
            with self.subTest(mode=mode):
                self.file.chmod(mode)
                self.run_config("development", self.file, allowed=False)

    def test_a_private_file_owned_by_someone_else_is_rejected(self) -> None:
        with (
            patch("platform_env.os.geteuid", return_value=os.geteuid() + 1),
            self.assertRaisesRegex(ValueError, "own the environment file"),
        ):
            check("local", self.file)

    def test_links_and_special_files(self) -> None:
        alias = self.root / "alias"
        alias.symlink_to(self.file)
        self.run_config("local", alias, allowed=False)
        alias.unlink()
        alias.hardlink_to(self.file)
        self.run_config("local", self.file, allowed=False)
        self.run_config("local", self.root, allowed=False)
        self.run_config("local", Path("/dev/null"), allowed=False)

    def test_only_the_checkout_examples_are_public(self) -> None:
        self.run_config("local", LOCAL, allowed=True)
        self.run_config("ci", LOCAL, allowed=True)
        self.run_config("development", DEVELOPMENT, allowed=True)
        copy = self.root / LOCAL.name
        copy.write_text("FIXTURE=synthetic-marker\n")
        copy.chmod(0o644)
        self.run_config("local", copy, allowed=False)

    def test_ci_requires_the_local_fixture(self) -> None:
        self.run_config("ci", self.file, allowed=False)
