"""Offline regression checks for the size-limit ratchet."""

import json
import tempfile
import unittest
from pathlib import Path

from check_size import (
    code_lines,
    excess,
    problems,
    read_limits,
    ruff_excess,
    tighten,
)

ROOT = Path("/repo")


def finding(code: str, message: str, file: str) -> dict[str, str]:
    return {"code": code, "message": message, "filename": str(ROOT / file)}


class RuffExcessTests(unittest.TestCase):
    def test_sums_each_functions_amount_over_the_limit_by_file(self) -> None:
        report = [
            finding("C901", "`load` is too complex (13 > 10)", "a.py"),
            finding("C901", "`parse` is too complex (11 > 10)", "a.py"),
            finding(
                "PLR0913", "Too many arguments in function definition (6 > 4)", "b.py"
            ),
        ]
        self.assertEqual(
            ruff_excess(report, ROOT, {"a.py", "b.py"}),
            {"complexity": {"a.py": 4}, "parameters": {"b.py": 2}},
        )

    def test_leaves_out_untracked_files_and_other_rules(self) -> None:
        report = [
            finding("C901", "`main` is too complex (16 > 10)", "scratch.py"),
            finding("E501", "Line too long (120 > 88)", "a.py"),
        ]
        self.assertEqual(
            ruff_excess(report, ROOT, {"a.py"}),
            {"complexity": {}, "parameters": {}},
        )

    def test_rejects_a_report_it_cannot_read(self) -> None:
        with self.assertRaises(ValueError):
            _ = ruff_excess({"not": "a list"}, ROOT, set())
        with self.assertRaises(ValueError):
            _ = ruff_excess([finding("C901", "too complex", "a.py")], ROOT, {"a.py"})


class CodeLineTests(unittest.TestCase):
    def test_counts_lines_that_are_not_blank_or_comments(self) -> None:
        source = '"""Doc."""\n\n# note\nx = 1  # trailing\n    # indented\ny = 2\n'
        self.assertEqual(code_lines(source), 3)


class ExcessTests(unittest.TestCase):
    def test_adds_lines_over_the_file_limit(self) -> None:
        sources = {"big.py": "x = 1\n" * 405, "small.py": "x = 1\n"}
        measured = excess({"complexity": {}, "parameters": {}}, sources)
        self.assertEqual(measured["lines"], {"big.py": 5})


class ProblemTests(unittest.TestCase):
    def test_growth_beyond_an_allowance_fails(self) -> None:
        found = problems(
            {"complexity": {"a.py": 3}, "parameters": {}, "lines": {}},
            {"complexity": {"a.py": 2}, "parameters": {}, "lines": {}},
        )
        self.assertEqual(len(found), 1)
        self.assertIn("a.py has 3 excess complexity points", found[0])

    def test_new_code_over_a_limit_fails(self) -> None:
        found = problems(
            {"complexity": {}, "parameters": {"new.py": 1}, "lines": {}},
            {"complexity": {}, "parameters": {}, "lines": {}},
        )
        self.assertIn("new.py has 1 excess parameter,", found[0])

    def test_an_allowance_no_longer_needed_asks_for_tightening(self) -> None:
        found = problems(
            {"complexity": {}, "parameters": {}, "lines": {"a.py": 4}},
            {"complexity": {}, "parameters": {}, "lines": {"a.py": 9}},
        )
        self.assertIn("--tighten", found[0])

    def test_matching_allowances_pass(self) -> None:
        current = {"complexity": {"a.py": 2}, "parameters": {}, "lines": {}}
        self.assertEqual(problems(current, current), [])


class TightenTests(unittest.TestCase):
    def test_lowers_and_never_raises_or_adds(self) -> None:
        tightened = tighten(
            {"complexity": {"a.py": 1, "b.py": 9}, "parameters": {}, "lines": {}},
            {"complexity": {"a.py": 4, "b.py": 2}, "parameters": {}, "lines": {}},
        )
        self.assertEqual(
            tightened,
            {"complexity": {"a.py": 1, "b.py": 2}, "parameters": {}, "lines": {}},
        )


class ReadLimitsTests(unittest.TestCase):
    def read(self, content: object) -> dict[str, dict[str, int]]:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "size-limits.json"
            _ = path.write_text(json.dumps(content), encoding="utf-8")
            return read_limits(path)

    def test_reads_every_limit(self) -> None:
        content = {"complexity": {"a.py": 2}, "parameters": {}, "lines": {"b.py": 7}}
        self.assertEqual(self.read(content), content)

    def test_rejects_a_missing_or_unknown_limit(self) -> None:
        with self.assertRaises(ValueError):
            _ = self.read({"complexity": {}, "parameters": {}})
        with self.assertRaises(ValueError):
            _ = self.read(
                {"complexity": {}, "parameters": {}, "lines": {}, "statements": {}}
            )

    def test_rejects_counts_that_are_not_whole_numbers_above_zero(self) -> None:
        for count in (0, -1, 1.5, True, "3"):
            with self.subTest(count=count), self.assertRaises(ValueError):
                _ = self.read(
                    {"complexity": {"a.py": count}, "parameters": {}, "lines": {}}
                )


if __name__ == "__main__":
    _ = unittest.main()
