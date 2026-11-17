"""Offline regression checks for the check that every test-named file runs."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from uncollected_tests import Suite, package_suite, uncollected

SCRIPT = Path(__file__).resolve().parent / "uncollected_tests.py"
PYPROJECT = """
[tool.pytest.ini_options]
testpaths = ["tests"]
addopts = "--strict-markers"
"""


class PackageSuiteTests(unittest.TestCase):
    def test_testpaths_and_default_file_patterns_are_read(self) -> None:
        self.assertEqual(
            package_suite("packages/demo", PYPROJECT),
            Suite(("packages/demo/tests/",), ("test_*.py", "*_test.py")),
        )

    def test_configured_file_patterns_replace_the_defaults(self) -> None:
        text = "\n".join(
            [
                "[tool.pytest.ini_options]",
                'testpaths = ["a", "b"]',
                'python_files = "check_*.py"',
            ]
        )
        self.assertEqual(
            package_suite("packages/demo", text),
            Suite(("packages/demo/a/", "packages/demo/b/"), ("check_*.py",)),
        )

    def test_without_testpaths_pytest_collects_the_package(self) -> None:
        self.assertEqual(
            package_suite("packages/demo", "[tool.pytest.ini_options]\n"),
            Suite(("packages/demo/",), ("test_*.py", "*_test.py")),
        )

    def test_a_package_without_pytest_settings_runs_no_tests(self) -> None:
        self.assertIsNone(package_suite("packages/demo", "[project]\nname = 'demo'\n"))


class UncollectedTests(unittest.TestCase):
    suites = (
        Suite(("packages/demo/tests/",), ("test_*.py", "*_test.py")),
        Suite(("scripts/",), ("test_*.py",), recursive=False),
    )

    def test_files_inside_a_suite_are_collected(self) -> None:
        files = [
            "packages/demo/tests/test_a.py",
            "packages/demo/tests/nested/b_test.py",
            "scripts/test_tool.py",
            "packages/demo/src/demo/testing.py",
            "README.md",
        ]
        self.assertEqual(uncollected(files, self.suites), [])

    def test_test_named_files_outside_every_suite_are_reported(self) -> None:
        files = [
            "packages/demo/src/demo/test_helpers.py",
            "packages/other/tests/test_a.py",
            "scripts/tool_test.py",
            "scripts/nested/test_tool.py",
            "packages/demo/tests/.cache/test_a.py",
            "packages/demo/tests/build/test_a.py",
        ]
        self.assertEqual(
            uncollected(files, self.suites),
            [
                f"{file} is named like a test, but no test run collects it."
                for file in files
            ],
        )


class CommandTests(unittest.TestCase):
    def test_the_command_checks_the_tracked_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "packages/demo/tests").mkdir(parents=True)
            (root / "scripts").mkdir()
            _ = (root / "packages/demo/pyproject.toml").write_text(
                PYPROJECT, encoding="utf-8"
            )
            _ = (root / "packages/demo/tests/test_a.py").write_text(
                "", encoding="utf-8"
            )
            _ = (root / "scripts/test_tool.py").write_text("", encoding="utf-8")
            _ = subprocess.run(["git", "init", "-q", directory], check=True)
            _ = subprocess.run(["git", "-C", directory, "add", "."], check=True)

            def run() -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    [sys.executable, str(SCRIPT)],
                    cwd=directory,
                    capture_output=True,
                    text=True,
                    check=False,
                )

            result = run()
            self.assertEqual(result.returncode, 0, result.stderr)
            _ = (root / "packages/demo/test_stray.py").write_text("", encoding="utf-8")
            _ = subprocess.run(["git", "-C", directory, "add", "."], check=True)
            result = run()
            self.assertEqual(result.returncode, 1)
            self.assertIn(
                "packages/demo/test_stray.py is named like a test", result.stderr
            )


if __name__ == "__main__":
    unittest.main()
