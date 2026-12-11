"""Cutover updates only the data root and preserves the host secret file."""

import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from lake_cutover_env import main


class CutoverEnv(unittest.TestCase):
    def test_preflight_then_switch_and_rollback(self) -> None:
        with TemporaryDirectory() as directory:
            file = Path(directory) / ".env"
            original = "# client\nTOKEN=fixture\nDUCKLAKE_DATA_PATH=/old"
            file.write_text(original)
            file.chmod(0o600)
            main(["--check", str(file), "s3://lake/t/"])
            self.assertEqual(file.read_text(), original)
            main([str(file), "s3://lake/t/"])
            self.assertIn("DUCKLAKE_DATA_PATH=s3://lake/t/\n", file.read_text())
            main([str(file), "/var/lib/analytics/lake"])
            self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
            self.assertEqual(
                file.read_text(),
                "# client\nTOKEN=fixture\nDUCKLAKE_DATA_PATH=/var/lib/analytics/lake\n",
            )

    def test_symlink_rejected_during_preflight(self) -> None:
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target"
            target.write_text("DUCKLAKE_DATA_PATH=/lake\n")
            alias = target.with_name("alias")
            alias.symlink_to(target)
            with self.assertRaisesRegex(ValueError, "regular"):
                main(["--check", str(alias), "/lake"])
            self.assertEqual(target.read_text(), "DUCKLAKE_DATA_PATH=/lake\n")
