"""Offline checks of the release a passing push to main makes."""

import tempfile
import unittest
from pathlib import Path

from release import (
    TAG_PREFIX,
    cut,
    entries,
    next_version,
    nightly_notes,
    notes,
    pending,
    release,
    release_problems,
    section,
    unreleased,
)

CHANGELOG = """# Changelog

Intro: entries go under `## Unreleased`.

## Unreleased

- Fix: a load retries. Upgrade step: none.

- A new source,
  wrapped. Upgrade step: none; the next load fills it.

## 4.0.0

- Breaking: a column is gone. Upgrade step: edit models.
"""


class ReleaseTests(unittest.TestCase):
    def test_pending(self) -> None:
        self.assertTrue(pending(CHANGELOG))
        self.assertFalse(pending("# Changelog\n\n## Unreleased\n\n## 1.0.0\n\n- x\n"))
        with self.assertRaises(ValueError):
            pending("# Changelog\n\n## 1.0.0\n\n- x\n")

    def test_next_version(self) -> None:
        self.assertEqual(next_version("4.0.0", ["Breaking: x", "Fix: y"]), "5.0.0")
        self.assertEqual(next_version("4.1.2", ["Fix: x", "Fix: y"]), "4.1.3")
        self.assertEqual(next_version("4.1.2", ["Fix: x", "New y"]), "4.2.0")
        with self.assertRaises(ValueError):
            next_version("4.0", ["x"])

    def test_cut_moves_entries_under_the_version(self) -> None:
        released = cut(CHANGELOG, "4.1.0")
        self.assertIn("## Unreleased\n\n## 4.1.0\n\n- Fix: a load", released)
        self.assertIn("fills it.\n\n## 4.0.0\n\n- Breaking:", released)
        self.assertTrue(
            released.startswith(
                "# Changelog\n\nIntro: entries go under `## Unreleased`.\n\n"
            )
        )
        self.assertFalse(pending(released))
        pin = "# The pin.\nTOOLKIT_VERSION=4.1.0\n"
        self.assertEqual(release_problems("4.1.0", released, pin), [])
        with self.assertRaises(ValueError):
            cut(released, "4.2.0")

    def test_release_problems(self) -> None:
        old_pin = "TOOLKIT_VERSION=4.0.0\n"
        self.assertEqual(
            release_problems("4.1.0", CHANGELOG, old_pin),
            [
                '"## Unreleased" has entries; a release leaves it empty.',
                '"## 4.1.0" is not the newest section.',
                "examples/sample-client/toolkit.env does not pin 4.1.0.",
            ],
        )

    def test_notes(self) -> None:
        body = section(CHANGELOG, "4.0.0")
        self.assertTrue(notes("5.0.0", body).startswith("**Upgrade: needs steps.**"))
        self.assertIn("- Breaking: a column is gone.", notes("5.0.0", body))
        restart = notes("4.1.0", unreleased(CHANGELOG))
        self.assertTrue(restart.startswith("**Upgrade: restart only.**"))
        self.assertIn(f"`./scripts/platform local release {TAG_PREFIX}4.1.0`", restart)
        self.assertTrue(
            notes("4.1.1", "- No step named.").startswith("**Upgrade: needs")
        )

    def test_a_wrapped_upgrade_step_of_none_needs_no_step(self) -> None:
        wrapped = "- A change. Upgrade\n  step: none; it builds next time."
        self.assertTrue(
            notes("4.1.0", wrapped).startswith("**Upgrade: restart only.**")
        )

    def test_release_rewrites_the_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "VERSION").write_text("4.0.0\n")
            (root / "CHANGELOG.md").write_text(CHANGELOG)
            pin = root / "examples/sample-client/toolkit.env"
            pin.parent.mkdir(parents=True)
            pin.write_text("# The pin.\nTOOLKIT_VERSION=4.0.0\n")
            self.assertEqual(release(root / "notes.md", root), "4.1.0")
            self.assertEqual((root / "VERSION").read_text(), "4.1.0\n")
            self.assertEqual(pin.read_text(), "# The pin.\nTOOLKIT_VERSION=4.1.0\n")
            self.assertFalse(pending((root / "CHANGELOG.md").read_text()))
            written = (root / "notes.md").read_text()
            self.assertTrue(written.startswith("**Upgrade: restart only.**"))

    def test_nightly_notes(self) -> None:
        text = nightly_notes("abc123", CHANGELOG)
        self.assertTrue(text.startswith("**Nightly build of abc123.**"))
        self.assertIn("- Fix: a load retries.", text)
        self.assertNotIn("Breaking", text)
        empty = nightly_notes("abc123", cut(CHANGELOG, "4.1.0"))
        self.assertIn("No changes since the latest release.", empty)

    def test_entries_keep_wrapped_lines(self) -> None:
        self.assertEqual(
            entries("- One\n  two.\n\n- Three."), ["One\n  two.", "Three."]
        )


if __name__ == "__main__":
    unittest.main()
