"""The shell copies of the environment names equal the Python tuple."""

import re
import runpy
import unittest
from pathlib import Path
from typing import cast

ROOT = Path(__file__).resolve().parent.parent
DECLARED = cast(
    dict[str, tuple[str, ...]],
    runpy.run_path(
        str(ROOT / "packages/client-config/src/analytics_client_config/environments.py")
    ),
)


def alternatives(path: str, pattern: str) -> list[str]:
    """The ``a|b|c`` names the one line of ``path`` matching ``pattern`` lists."""
    (found,) = re.finditer(pattern, (ROOT / path).read_text(), re.MULTILINE)
    return found.group(1).split("|")


class EnvironmentNames(unittest.TestCase):
    def test_the_entrypoint_accepts_every_environment(self) -> None:
        accepted = alternatives(
            "scripts/container-entrypoint.sh", r"^ +([a-z|]+)\) ;;$"
        )
        self.assertEqual(tuple(accepted), DECLARED["ENVIRONMENTS"])

    def test_the_dispatcher_offers_only_environments(self) -> None:
        offered = alternatives("scripts/platform", r'echo "Usage: \$0 <([a-z|]+)> ')
        self.assertLessEqual(set(offered), set(DECLARED["ENVIRONMENTS"]))

    def test_runtime_environments_leave_out_ci(self) -> None:
        self.assertEqual(
            DECLARED["RUNTIME_ENVIRONMENTS"], ("local", "development", "production")
        )


if __name__ == "__main__":
    _ = unittest.main()
