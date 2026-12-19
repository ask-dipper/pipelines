"""Offline regression checks for the run tag spelling scan."""

import unittest

from run_tag_spellings import HOME, findings


def _found(text: str, path: str = "packages/x/src/x/a.py") -> list[str]:
    return findings([(path, text)])


class FindingsTest(unittest.TestCase):
    def test_finds_a_tag_constant_outside_its_home(self) -> None:
        self.assertEqual(
            _found('READ_FROM = "analytics/read_from"\n'),
            ["packages/x/src/x/a.py:1: analytics/read_from"],
        )

    def test_finds_a_tag_used_as_a_key_or_looked_up(self) -> None:
        text = (
            'tags = {"analytics/run-lane": "work"}\n'
            'lane = tags["analytics/run-lane"]\n'
            'actor = run.tags.get("dipper/started-by")\n'
        )
        self.assertEqual(
            _found(text),
            [
                "packages/x/src/x/a.py:1: analytics/run-lane",
                "packages/x/src/x/a.py:2: analytics/run-lane",
                "packages/x/src/x/a.py:3: dipper/started-by",
            ],
        )

    def test_passes_the_home_and_imported_names(self) -> None:
        self.assertEqual(_found('RUN_LANE = "analytics/run-lane"\n', HOME), [])
        self.assertEqual(_found("tags = {RUN_LANE: 'work'}\n"), [])

    def test_passes_a_path_that_only_looks_like_a_tag(self) -> None:
        text = 'TableSpec("metrics", "analytics/metrics", FIELDS)\n'
        self.assertEqual(_found(text), [])

    def test_passes_text_that_is_not_a_whole_tag(self) -> None:
        self.assertEqual(_found('NOTE = "see analytics/run-lane"\n'), [])


if __name__ == "__main__":
    unittest.main()
