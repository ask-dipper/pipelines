"""Offline regression checks for the suppression reason check."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from check_suppressions import problems

SCRIPT = Path(__file__).resolve().parent / "check_suppressions.py"


class ReasonTests(unittest.TestCase):
    def test_a_reason_after_each_pragma_passes(self) -> None:
        source = "\n".join(
            [
                "a = f()  # pyright: ignore[reportAny]  # dlt returns Any here",
                "b = g()  # type: ignore[attr-defined]  # stub lacks this method",
                "c = h()  # noqa: E501 the URL cannot be split",
                "d = i()  # noqa: BLE001, G004  # wraps any failure in a domain error",
                "e = j()  # pyright: ignore[reportAny] - third-party callback type",
                "",
            ]
        )
        self.assertEqual(problems("ok.py", source), [])

    def test_a_missing_reason_is_reported_with_its_line(self) -> None:
        source = "\n".join(
            [
                "a = f()  # pyright: ignore[reportAny]",
                "b = g()  # type: ignore[attr-defined]",
                "c = h()  # noqa: E501",
                "d = i()  # noqa: E501, BLE001  # why",
                "",
            ]
        )
        self.assertEqual(
            problems("bad.py", source),
            [
                "bad.py:1: `# pyright: ignore[reportAny]` needs a reason after it",
                "bad.py:2: `# type: ignore[attr-defined]` needs a reason after it",
                "bad.py:3: `# noqa: E501` needs a reason after it",
                "bad.py:4: `# noqa: E501, BLE001` needs a reason after it",
            ],
        )

    def test_a_blanket_suppression_is_reported(self) -> None:
        source = "a = f()  # pyright: ignore  # too broad\nb = g()  # type: ignore\n"
        source += "c = h()  # noqa  # too broad\n"
        self.assertEqual(
            problems("blanket.py", source),
            [
                "blanket.py:1: `# pyright: ignore` must name the rule in brackets",
                "blanket.py:2: `# type: ignore` must name the rule in brackets",
                "blanket.py:3: `# noqa` must name the rule codes",
            ],
        )

    def test_a_pragma_inside_a_string_is_not_a_suppression(self) -> None:
        source = 'text = "x = 1  # pyright: ignore[reportAny]"\n'
        self.assertEqual(problems("string.py", source), [])

    def test_the_command_fails_for_a_file_without_a_reason(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "sample.py"
            target.write_text("a = f()  # noqa: E501\n", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(target)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("needs a reason after it", result.stderr)
            target.write_text("a = f()  # noqa: E501  # long URL\n", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(target)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
