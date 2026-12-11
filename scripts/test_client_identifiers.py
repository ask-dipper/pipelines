"""Offline regression checks for the client identifier scan."""

import unittest

from client_identifiers import digest, findings, read_denylist

# A made-up identifier: the check works on digests and never sees this name.
LISTED = read_denylist(f"# comment\n\n5:{digest('acmeq')}\n")


class FindingsTest(unittest.TestCase):
    def test_finds_an_identifier_inside_a_code_or_flag(self) -> None:
        text = 'house = "ACMEQPA"\nok = 1\nrun --acmeq-size\n'
        self.assertEqual(findings([("a.py", text)], LISTED), ["a.py:1", "a.py:3"])

    def test_reports_a_line_once(self) -> None:
        self.assertEqual(findings([("a.md", "AcmeQ and acmeq")], LISTED), ["a.md:1"])

    def test_passes_text_without_an_identifier(self) -> None:
        self.assertEqual(findings([("a.md", "acme quilts, acm eq")], LISTED), [])

    def test_passes_everything_without_a_list(self) -> None:
        self.assertEqual(findings([("a.md", "acmeq")], {}), [])


if __name__ == "__main__":
    unittest.main()
