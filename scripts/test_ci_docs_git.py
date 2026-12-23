"""Offline checks of CI routing on real Git histories: with this tree as a
repository of its own, and as a folder of another one."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from release import TAG_PREFIX


class GitRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git("init", "--initial-branch=main")
        self.git("config", "user.email", "ci@example.invalid")
        self.git("config", "user.name", "CI test")

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", "-c", "commit.gpgsign=false", *args],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def commit(self, message: str) -> str:
        self.git("add", ".")
        self.git("commit", "-m", message)
        return self.git("rev-parse", "HEAD")

    def route(self, *args: str) -> subprocess.CompletedProcess[str]:
        script = Path(__file__).with_name("ci_docs.py").resolve()
        return subprocess.run(
            [sys.executable, str(script), *args],
            cwd=self.root,
            capture_output=True,
            text=True,
        )

    def test_git_routing(self) -> None:
        (self.root / "README.md").write_text("Initial\n")
        base = self.commit("initial")
        (self.root / "README.md").write_text("Updated\n")
        self.commit("docs")
        self.assertEqual(
            self.route(base, "HEAD").stdout.splitlines()[0], "docs_only=true"
        )
        self.assertEqual(
            self.route("missing-revision", "HEAD").stdout.splitlines()[0],
            "docs_only=false",
        )
        # Nothing changed, so nothing runs.
        self.assertEqual(
            self.route("HEAD", "HEAD").stdout.splitlines(),
            [
                "docs_only=true",
                "packages=[]",
                "integration=false",
                "dbt_checks=none",
                "upgrade=false",
            ],
        )
        (self.root / "runtime.py").write_text("pass\n")
        before_rename = self.commit("mixed")
        self.assertEqual(
            self.route(base, "HEAD").stdout.splitlines()[0], "docs_only=false"
        )
        self.git("mv", "runtime.py", "AGENTS.md")
        self.commit("rename")
        self.assertEqual(
            self.route(before_rename, "HEAD").stdout.splitlines()[0], "docs_only=false"
        )

    def test_documentation_failures(self) -> None:
        (self.root / "README.md").write_text("Initial\n")
        (self.root / "AGENTS.md").write_text("Guide\n")
        base = self.commit("initial")
        (self.root / "README.md").write_text("[broken](missing.md)\n")
        self.commit("broken link")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        (self.root / "README.md").write_text("[external](https://example.com)\n")
        (self.root / "AGENTS.md").unlink()
        (self.root / "AGENTS.md").symlink_to("missing.md")
        self.commit("broken symlink")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        (self.root / "AGENTS.md").unlink()
        (self.root / "AGENTS.md").write_text("Guide\n")
        self.commit("fix symlink")
        self.assertEqual(self.route(base, "HEAD").returncode, 0)
        # is_doc controls lane selection, not link coverage. Non-README
        # runbooks outside docs/ must still reject broken local links.
        runbook = self.root / "deploy/dagster/runbook.md"
        runbook.parent.mkdir(parents=True)
        runbook.write_text("[broken](missing.md)\n")
        self.commit("broken runbook link")
        self.assertNotEqual(self.route(base, "HEAD").returncode, 0)
        runbook.write_text("[root](../../README.md)\n")
        self.commit("fix runbook link")
        self.assertEqual(self.route(base, "HEAD").returncode, 0)
        # `.agents/` is the only shared agent directory (AGENTS.md).
        (self.root / ".agent").mkdir()
        (self.root / ".agent" / "notes.md").write_text("Notes\n")
        self.commit("singular agent directory")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(".agent/", result.stderr)

    def test_working_tree_and_full_routing(self) -> None:
        model = self.root / "packages/transformations/dbt/models/orders.sql"
        model.parent.mkdir(parents=True)
        model.write_text("select 1\n")
        # A link shown as inline code is an example, not a link.
        (self.root / "README.md").write_text("Write `[old](path)` to link.\n")
        base = self.commit("initial")

        # With only a base, uncommitted and untracked files are routed.
        model.write_text("select 2\n")
        result = self.route(base)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('packages=["transformations", "sample-client"]', result.stdout)
        self.assertIn("dbt_checks=changed", result.stdout)
        self.git("checkout", "--", ".")
        (self.root / "packages/ingestion/src").mkdir(parents=True)
        (self.root / "packages/ingestion/src/source.py").write_text("pass\n")
        result = self.route(base)
        self.assertIn('packages=["ingestion"]', result.stdout)
        self.assertIn("dbt_checks=none", result.stdout)
        (self.root / "packages/ingestion/src/source.py").unlink()

        # A contract change without a CHANGELOG.md entry fails.
        (self.root / "contract.json").write_text("{}\n")
        result = self.route(base)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CHANGELOG.md", result.stderr)
        (self.root / "CHANGELOG.md").write_text("## Unreleased\n")
        self.assertEqual(self.route(base).returncode, 0)

        # An unchanged broken link fails only the full check.
        (self.root / "docs").mkdir()
        (self.root / "docs/old.md").write_text("[broken](missing.md)\n")
        head = self.commit("broken link")
        model.write_text("select 3\n")
        self.assertEqual(self.route(head).returncode, 0)
        self.git("checkout", "--", ".")
        result = self.route()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("docs/old.md", result.stderr)
        (self.root / "docs/old.md").write_text("Fixed\n")
        self.commit("fix link")

        # Without a base, every check runs.
        result = self.route()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            'packages=["ingestion", "transformations", "client-config", '
            '"sample-client"]',
            result.stdout,
        )
        self.assertIn("dbt_checks=all", result.stdout)
        self.assertEqual(self.route("a", "b", "c").returncode, 2)

    def write_release(self, version: str, unreleased: str = "") -> None:
        pin = self.root / "examples/sample-client/toolkit.env"
        pin.parent.mkdir(parents=True, exist_ok=True)
        pin.write_text(f"TOOLKIT_VERSION={version}\n")
        (self.root / "VERSION").write_text(f"{version}\n")
        (self.root / "CHANGELOG.md").write_text(
            f"# Changelog\n\n## Unreleased\n{unreleased}\n"
            f"## {version}\n\n- A change. Upgrade step: none.\n"
        )

    def test_only_a_tagged_release_changes_release_files(self) -> None:
        self.write_release("1.0.0")
        base = self.commit("initial")

        # An uncommitted change to VERSION fails.
        (self.root / "VERSION").write_text("1.1.0\n")
        result = self.route(base)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Only the release job", result.stderr)

        # A committed release without its tag fails; with the tag it passes.
        self.write_release("1.1.0")
        self.commit("Release v1.1.0")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"No tag {TAG_PREFIX}1.1.0", result.stderr)
        self.git("tag", f"{TAG_PREFIX}1.1.0")
        result = self.route(base, "HEAD")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("upgrade=false", result.stdout)

        # A tagged commit that leaves entries under Unreleased fails.
        self.write_release("1.2.0", "\n- Left behind.\n")
        self.commit("Hand-made")
        self.git("tag", f"{TAG_PREFIX}1.2.0")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a release", result.stderr)

    def test_a_merge_brings_in_only_a_tagged_release(self) -> None:
        self.write_release("1.0.0")
        base = self.commit("initial")
        self.git("tag", f"{TAG_PREFIX}1.0.0")
        self.git("checkout", "-b", "feature")
        (self.root / "README.md").write_text("Text\n")
        self.commit("A feature")
        self.git("checkout", "main")
        self.write_release("1.1.0")
        self.commit("Release v1.1.0")
        self.git("tag", f"{TAG_PREFIX}1.1.0")
        changelog = self.root / "CHANGELOG.md"
        text = changelog.read_text()
        changelog.write_text(text.replace("Unreleased\n", "Unreleased\n\n- New.\n"))
        main = self.commit("After the release")

        # A branch updated from main after a release passes.
        self.git("checkout", "feature")
        self.git("merge", "--no-ff", "--message", "Update from main", "main")
        for arguments in ([main], [main, "HEAD"], [base, "HEAD"]):
            result = self.route(*arguments)
            self.assertEqual(result.returncode, 0, result.stderr)

        # A merge that goes back to an older release fails.
        self.git("checkout", "-b", "older", base)
        (self.root / "README.md").write_text("Older\n")
        self.commit("An older branch")
        self.git("checkout", "main")
        self.git("merge", "--no-ff", "--no-commit", "older")
        self.write_release("1.0.0")
        self.commit("Merge an older branch")
        result = self.route(main, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"No tag {TAG_PREFIX}1.0.0", result.stderr)

        # So does a merge of a branch that changed the files by hand.
        self.git("checkout", "-b", "hand-made", base)
        self.write_release("1.2.0")
        self.commit("Hand-made")
        self.git("checkout", "-b", "target", base)
        self.git("merge", "--no-ff", "--message", "Merge it", "hand-made")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"No tag {TAG_PREFIX}1.2.0", result.stderr)

        # Or one that changes the sample pin while it brings in a release.
        self.git("checkout", "-b", "pin", base)
        self.git("merge", "--no-ff", "--no-commit", f"{TAG_PREFIX}1.1.0")
        pin = self.root / "examples/sample-client/toolkit.env"
        pin.write_text("TOOLKIT_VERSION=1.0.0\n")
        self.commit("Merge main, but not its pin")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a release", result.stderr)

    def test_deleting_a_release_file_fails(self) -> None:
        self.write_release("1.0.0")
        base = self.commit("initial")
        (self.root / "VERSION").unlink()
        self.commit("Drop VERSION")
        result = self.route(base, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a release", result.stderr)


class NestedGitRoutingTests(GitRoutingTests):
    """The same routing in a folder of another repository, whose root has its
    own files of the same names."""

    def setUp(self) -> None:
        super().setUp()
        self.outer = self.root
        self.write_release("9.9.9")
        (self.root / "AGENTS.md").write_text("[broken](missing.md)\n")
        self.first = self.commit("The outer repository")
        self.git("tag", "v9.9.9")
        self.root = self.outer / "pipelines"
        self.root.mkdir()

    def test_a_change_outside_the_folder_selects_nothing(self) -> None:
        self.write_release("1.0.0")
        base = self.commit("initial")
        for name in ("VERSION", "contract.json", "packages/ui/x.ts"):
            path = self.outer / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("Changed\n")
        for arguments in ([base], [base, "HEAD"]):
            # The working tree, then the same change committed.
            if len(arguments) == 2:
                self.git("add", "--all", str(self.outer))
                self.git("commit", "--message", "Outside")
            result = self.route(*arguments)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("packages=[]", result.stdout)
            self.assertIn("integration=false", result.stdout)
            self.assertIn("dbt_checks=none", result.stdout)
            self.assertIn("upgrade=false", result.stdout)

    def test_a_deleted_or_moved_file_is_a_change(self) -> None:
        source = self.root / "packages/ingestion/src/source.py"
        source.parent.mkdir(parents=True)
        source.write_text("pass\n")
        (self.root / "README.md").write_text("Text\n")
        base = self.commit("initial")
        self.git("mv", str(source), str(self.outer / "source.py"))
        self.commit("move out")
        for arguments in ([base], [base, "HEAD"]):
            self.assertIn('packages=["ingestion"]', self.route(*arguments).stdout)

    def test_the_release_check_starts_where_the_folder_was_added(self) -> None:
        # The folder's own history, with a release, joins the outer history as
        # a merge whose first parent has no such folder.
        self.git("checkout", "--orphan", "imported")
        self.git("rm", "-r", "--force", "--quiet", str(self.outer))
        self.root.mkdir(exist_ok=True)
        self.write_release("1.0.0")
        release = self.commit("Release v1.0.0")
        self.git("tag", f"{TAG_PREFIX}1.0.0")
        (self.root / "README.md").write_text("Text\n")
        self.commit("After the release")
        self.git("checkout", "main")
        self.root.mkdir(exist_ok=True)
        self.git(
            *("merge", "--no-ff", "--allow-unrelated-histories"),
            *("--message", "Import", "imported"),
        )
        for base in (release, self.first, "HEAD^"):
            result = self.route(base, "HEAD")
            self.assertEqual(result.returncode, 0, result.stderr)

        # Later releases of either side pass, and a hand-made change fails.
        self.write_release("1.1.0")
        self.commit("Release v1.1.0")
        self.git("tag", f"{TAG_PREFIX}1.1.0")
        (self.outer / "VERSION").write_text("9.9.10\n")
        self.git("commit", "--all", "--message", "Release the outer repository")
        result = self.route(release, "HEAD")
        self.assertEqual(result.returncode, 0, result.stderr)
        (self.root / "VERSION").write_text("1.2.0\n")
        self.commit("Hand-made")
        result = self.route(release, "HEAD")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a release", result.stderr)


if __name__ == "__main__":
    unittest.main()
