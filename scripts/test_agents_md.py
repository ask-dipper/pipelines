"""Offline regression checks for the agent guide check."""

import subprocess
import tempfile
import unittest
from pathlib import Path

from agents_md import MAX_LINES, guides, problems


def repository(files: dict[str, str], links: dict[str, str]) -> Path:
    root = Path(tempfile.mkdtemp())
    _ = subprocess.run(["git", "init", "-q", str(root)], check=True)
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(text, encoding="utf-8")
    for name, target in links.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(target)
    _ = subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
    return root


class AgentsMdTests(unittest.TestCase):
    def test_passes_a_short_guide_with_its_claude_link(self) -> None:
        root = repository(
            {"docs/AGENTS.md": "# Docs\n"}, {"docs/CLAUDE.md": "AGENTS.md"}
        )
        self.assertEqual(problems(root, guides(root)), [])

    def test_fails_a_guide_over_the_limit_once_however_many_links_reach_it(
        self,
    ) -> None:
        root = repository(
            {".agents/AGENTS.md": "line\n" * (MAX_LINES + 1)},
            {
                "AGENTS.md": ".agents/AGENTS.md",
                "CLAUDE.md": "AGENTS.md",
                ".pi/AGENTS.md": "../.agents/AGENTS.md",
            },
        )
        self.assertEqual(
            problems(root, guides(root)),
            [f".agents/AGENTS.md has {MAX_LINES + 1} lines. The limit is {MAX_LINES}."],
        )

    def test_fails_a_folder_guide_without_a_claude_link(self) -> None:
        root = repository({"deploy/AGENTS.md": "# Deploy\n"}, {})
        self.assertEqual(len(problems(root, guides(root))), 1)

    def test_fails_a_claude_file_that_is_a_copy_not_a_link(self) -> None:
        root = repository(
            {"deploy/AGENTS.md": "# Deploy\n", "deploy/CLAUDE.md": "# Deploy\n"}, {}
        )
        self.assertIn("deploy/CLAUDE.md", problems(root, guides(root))[0])

    def test_leaves_out_skill_files(self) -> None:
        root = repository({".agents/skills/x/AGENTS.md": "line\n" * 200}, {})
        self.assertEqual(guides(root), [])


if __name__ == "__main__":
    _ = unittest.main()
