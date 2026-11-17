"""Offline regression checks for the suppression reason check."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from check_suppressions import (
    compare,
    count_python,
    count_sql,
    problems,
    read_allowances,
    tighten,
)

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


class CountTests(unittest.TestCase):
    def test_each_comment_pragma_counts(self) -> None:
        source = "\n".join(
            [
                "a = f()  # noqa: E501 long URL here",
                "b = g()  # type: ignore[attr-defined]  # stub lacks it",
                "c = h()  # pyright: ignore[reportAny]  # untyped  # noqa: E501 x y",
                "# fmt: off",
                "d = [1,2]  # fmt: skip",
                "",
            ]
        )
        self.assertEqual(count_python(source), 6)

    def test_skipped_and_expected_failures_count(self) -> None:
        source = "\n".join(
            [
                "import pytest",
                "@pytest.mark.skip(reason='later')",
                "def test_a() -> None: ...",
                "@pytest.mark.skipif(True, reason='never')",
                "def test_b() -> None: ...",
                "@pytest.mark.xfail(reason='known')",
                "def test_c() -> None:",
                "    pytest.skip('not here')",
                "    pytest.xfail('known')",
                "",
            ]
        )
        self.assertEqual(count_python(source), 5)

    def test_strings_and_lookalikes_do_not_count(self) -> None:
        source = "\n".join(
            [
                'a = "x  # noqa: E501 inside a string"',
                "b = f'pytest.skip( {a}'",
                "c = '@pytest.mark.xfail'",
                "d = pytest.importorskip",
                "e = my_pytest.skip(1)",
                "# a comment that mentions pytest.skip( is not code",
                "",
            ]
        )
        self.assertEqual(count_python(source), 0)

    def test_sqlfluff_noqa_counts_in_sql(self) -> None:
        sql = "select 1 as a -- noqa: LT01\nselect 2 --noqa\nselect 3 -- no qa\n"
        self.assertEqual(count_sql(sql), 2)


class RatchetTests(unittest.TestCase):
    def test_counts_within_their_allowances_pass(self) -> None:
        self.assertEqual(compare({"a.py": 2}, {"a.py": 2}, "suppressions.json"), [])

    def test_a_count_over_its_allowance_fails(self) -> None:
        self.assertEqual(
            compare({"a.py": 3, "new.py": 1}, {"a.py": 2}, "suppressions.json"),
            [
                (
                    "a.py has 3 suppressions, but suppressions.json allows 2. "
                    "Fix the code instead; raising an allowance needs review."
                ),
                (
                    "new.py has 1 suppression, but suppressions.json allows 0. "
                    "Fix the code instead; raising an allowance needs review."
                ),
            ],
        )

    def test_a_count_under_its_allowance_must_be_tightened(self) -> None:
        self.assertEqual(
            compare({"a.py": 1}, {"a.py": 2, "gone.py": 1}, "suppressions.json"),
            [
                (
                    "a.py now has 1 of its 2 allowed in suppressions.json. "
                    "Run `python3 scripts/check_suppressions.py --tighten`."
                ),
                (
                    "gone.py now has 0 of its 1 allowed in suppressions.json. "
                    "Run `python3 scripts/check_suppressions.py --tighten`."
                ),
            ],
        )

    def test_tighten_lowers_allowances_and_never_raises_them(self) -> None:
        self.assertEqual(
            tighten(
                {"a.py": 1, "b.py": 5, "new.py": 2},
                {"a.py": 3, "b.py": 2, "gone.py": 4},
            ),
            {"a.py": 1, "b.py": 2},
        )

    def test_allowances_must_be_positive_whole_numbers(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "suppressions.json"
            _ = path.write_text('{"a.py": 2}', encoding="utf-8")
            self.assertEqual(read_allowances(path), {"a.py": 2})
            for text in ('["a.py"]', '{"a.py": 0}', '{"a.py": 1.5}', '{"a.py": true}'):
                with self.subTest(text=text):
                    _ = path.write_text(text, encoding="utf-8")
                    with self.assertRaises(ValueError):
                        _ = read_allowances(path)


class RepositoryTests(unittest.TestCase):
    def run_check(
        self, directory: str, *arguments: str
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *arguments],
            cwd=directory,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_the_ratchet_runs_over_tracked_files_and_tightens(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _ = subprocess.run(["git", "init", "-q", directory], check=True)
            _ = (root / "a.py").write_text(
                "x = f()  # noqa: E501 long URL here\n", encoding="utf-8"
            )
            _ = (root / "m.sql").write_text(
                "select 1 -- noqa: LT01\n", encoding="utf-8"
            )
            allowances = root / "suppressions.json"
            _ = allowances.write_text('{"a.py": 1}\n', encoding="utf-8")
            _ = subprocess.run(["git", "-C", directory, "add", "."], check=True)
            result = self.run_check(directory)
            self.assertEqual(result.returncode, 1)
            self.assertIn("m.sql has 1 suppression", result.stderr)
            _ = allowances.write_text('{"a.py": 2, "m.sql": 1}\n', encoding="utf-8")
            result = self.run_check(directory)
            self.assertEqual(result.returncode, 1)
            self.assertIn("a.py now has 1 of its 2", result.stderr)
            result = self.run_check(directory, "--tighten")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                json.loads(allowances.read_text(encoding="utf-8")),
                {"a.py": 1, "m.sql": 1},
            )
            self.assertEqual(self.run_check(directory).returncode, 0)


if __name__ == "__main__":
    unittest.main()
