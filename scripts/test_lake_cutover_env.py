"""Cutover updates only the selected settings and preserves the host secret file."""

import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from lake_cutover_env import main


class CutoverEnv(unittest.TestCase):
    def test_preflight_then_switch_and_rollback(self) -> None:
        with TemporaryDirectory() as directory:
            file = Path(directory) / ".env"
            original = "# client\nTOKEN=fixture\nDIPPER_LAKE_VOLUME=old"
            file.write_text(original)
            file.chmod(0o600)
            args = ["dipper", str(file), "s3://lake/t/", "/a b/key", "lake-vol"]
            main(["--check", *args])
            self.assertEqual(file.read_text(), original)
            main(args)
            self.assertIn(
                'DIPPER_LAKE_READER_SETTINGS_HOST_PATH="/a b/key"', file.read_text()
            )
            args[2] = "/var/lib/analytics/lake"
            main(args)
            self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
            self.assertEqual(
                file.read_text(),
                "# client\nTOKEN=fixture\nDUCKLAKE_DATA_PATH=/var/lib/analytics/lake\n"
                "DIPPER_LAKE_VOLUME=lake-vol\nDIPPER_LAKE_READER_SETTINGS_HOST_PATH=\n",
            )

    def test_symlink_rejected_during_preflight(self) -> None:
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target"
            target.write_text("DUCKLAKE_DATA_PATH=/lake\n")
            alias = target.with_name("alias")
            alias.symlink_to(target)
            with self.assertRaisesRegex(ValueError, "regular"):
                main(["--check", "pipelines", str(alias), "/lake", "/reader", "vol"])
            self.assertEqual(target.read_text(), "DUCKLAKE_DATA_PATH=/lake\n")
