"""Check the child at the point it accepts a program, in a fresh interpreter."""

import subprocess
import sys
from pathlib import Path

from analytics_ingestion.client_pipes import code_child

# This is the trusted test harness. It checks the OS restrictions directly,
# independently of what the restricted Python builtins make available.
BOUNDARY = """
import runpy
import socket
import sys

class Input:
    def readline(self):
        try:
            with open(sys.argv[0], "rb"):
                raise AssertionError("could open a file")
        except PermissionError:
            pass
        try:
            with socket.socket():
                raise AssertionError("could create a socket")
        except PermissionError:
            pass
        sys.stderr.write("restricted")
        return ""

sys.stdin = Input()
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""

NO_FILTER = """
import ctypes
import runpy
import sys

def unavailable(*args, **kwargs):
    raise OSError("missing system library")

ctypes.CDLL = unavailable
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def child(program: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-S", "-B", "-c", program, Path(code_child.__file__)],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=10,
        env={},
        check=True,
    )


def test_the_child_cannot_open_files_or_sockets_when_it_accepts_code() -> None:
    assert child(BOUNDARY).stderr == "restricted"


def test_the_child_refuses_work_when_the_filter_is_unavailable() -> None:
    output = child(NO_FILTER).stdout
    assert "ready" not in output
    assert "isolation" in output
    assert "missing system library" not in output
