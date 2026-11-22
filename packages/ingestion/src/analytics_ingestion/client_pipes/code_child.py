"""The process a pipe's Python runs in (ADR 0051). Standard library only.

The toolkit starts this file as a process of its own with an empty
environment, and talks to it over standard input and output, one JSON message
per line. The first line in says which function to call; after that each
request the code makes is a line out and its response the next line in, and
rows go out in batches. The process holds no key and opens no connection: the
toolkit sends each request and fills in the sign-in. Nothing here reads the
network, a file or the environment, so the same process can run in a container
with no network at all.

The code gets a short list of builtins, and each module it may import as that
module's public names only. ``code_rules.check_code`` has already refused code
that reaches for Python's internals.
"""

import base64
import builtins
import importlib
import json
import resource
import sys
import traceback
import types
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import IO, cast

FILE = "pipe.py"
BATCH = 100
MEMORY_BYTES = 2 * 1024**3
# Modules whose public names include ways to open a file: only these pass.
ONLY: Mapping[str, Sequence[str]] = {
    "io": ("StringIO", "BytesIO"),
    "gzip": ("compress", "decompress", "BadGzipFile"),
}
BUILTINS = [
    "abs",
    "all",
    "any",
    "bin",
    "bool",
    "bytearray",
    "bytes",
    "callable",
    "chr",
    "classmethod",
    "complex",
    "dict",
    "divmod",
    "enumerate",
    "filter",
    "float",
    "format",
    "frozenset",
    "hasattr",
    "hash",
    "hex",
    "id",
    "int",
    "isinstance",
    "issubclass",
    "iter",
    "len",
    "list",
    "map",
    "max",
    "min",
    "next",
    "object",
    "oct",
    "ord",
    "pow",
    "property",
    "range",
    "repr",
    "reversed",
    "round",
    "set",
    "slice",
    "sorted",
    "staticmethod",
    "str",
    "sum",
    "super",
    "tuple",
    "zip",
    "True",
    "False",
    "None",
    "NotImplemented",
    "Ellipsis",
    "__build_class__",
    "ArithmeticError",
    "AssertionError",
    "AttributeError",
    "BaseException",
    "Exception",
    "GeneratorExit",
    "IndexError",
    "KeyError",
    "LookupError",
    "NotImplementedError",
    "OverflowError",
    "RuntimeError",
    "StopIteration",
    "TypeError",
    "UnicodeDecodeError",
    "UnicodeError",
    "ValueError",
    "ZeroDivisionError",
]


class HttpError(Exception):
    """The toolkit refused a request, or the API couldn't be reached."""


class Response:
    """What the API answered."""

    def __init__(self, found: Mapping[str, object]) -> None:
        self.status: int = cast(int, found["status"])
        self.headers: dict[str, str] = cast(dict[str, str], found["headers"])
        self.text: str = cast(str, found.get("text") or "")
        self._body: str | None = cast(str | None, found.get("base64"))

    @property
    def ok(self) -> bool:
        return self.status < 400

    @property
    def content(self) -> bytes:
        if self._body is None:
            return self.text.encode()
        return base64.b64decode(self._body)

    def json(self) -> object:
        return cast(object, json.loads(self.text))


class Channel:
    """The pipe to the toolkit: messages out, answers in, rows in batches."""

    def __init__(self, reader: IO[str], writer: IO[str]) -> None:
        self.reader: IO[str] = reader
        self.writer: IO[str] = writer
        self.rows: list[object] = []
        self.sent: int = 0

    def send(self, message: Mapping[str, object]) -> None:
        _ = self.writer.write(json.dumps(message, default=str) + "\n")
        self.writer.flush()

    def read(self) -> Mapping[str, object]:
        line = self.reader.readline()
        if not line:
            raise SystemExit(0)
        return cast(Mapping[str, object], json.loads(line))

    def emit(self, item: object) -> None:
        rows = cast(list[object], item) if isinstance(item, list) else [item]
        if not all(isinstance(row, dict) for row in rows):
            raise TypeError("A resource yields rows as dicts, or lists of dicts")
        self.rows.extend(rows)
        if len(self.rows) >= BATCH:
            self.flush()

    def flush(self) -> None:
        if self.rows:
            self.sent += len(self.rows)
            self.send({"rows": self.rows})
            self.rows = []


class Http:
    """How the code reaches the API: through the toolkit, never directly."""

    def __init__(self, channel: Channel) -> None:
        self._channel: Channel = channel

    def get(self, path: str, **options: object) -> Response:
        """GET ``path`` under the pipe's base address. Options: params and
        headers, and binary=True to read ``content`` as bytes."""
        return self.request("GET", path, **options)

    def post(self, path: str, **options: object) -> Response:
        """POST to ``path``. Options: params, headers, json or data, binary."""
        return self.request("POST", path, **options)

    def request(self, method: str, path: str, **options: object) -> Response:
        unknown = set(options) - {"params", "headers", "json", "data", "binary"}
        if unknown:
            raise TypeError(f"http.request takes no {', '.join(sorted(unknown))}")
        self._channel.flush()
        self._channel.send({"request": {"method": method, "path": path, **options}})
        answer = self._channel.read()
        if "refused" in answer:
            raise HttpError(str(answer["refused"]))
        return Response(cast(Mapping[str, object], answer["response"]))

    def setting(self, name: str) -> dict[str, str]:
        """A value from the pipe's key form, for a header, a parameter or a
        body. The toolkit fills it in as it sends; the code never sees it."""
        return {"setting": name}


def _public(name: str) -> types.SimpleNamespace:
    """A module's public names, without the modules it imported."""
    module = importlib.import_module(name)
    names = ONLY.get(name) or [key for key in vars(module) if not key.startswith("_")]
    found = {key: cast(object, getattr(module, key)) for key in names}
    return types.SimpleNamespace(
        **{
            key: value
            for key, value in found.items()
            if not isinstance(value, types.ModuleType)
        }
    )


def _importer(allowed: frozenset[str]) -> Callable[..., object]:
    def load(name: str, *rest: object, **named: object) -> object:
        given = (*rest, None, None, None, 0)
        fromlist = named.get("fromlist", given[2])
        level = named.get("level", given[3])
        if level or name not in allowed:
            raise ImportError(f"A pipe's code may not import {name}")
        found = _public(name)
        if fromlist or "." not in name:
            return found
        # `import urllib.parse` binds urllib; give it only the part allowed.
        top, _, part = name.partition(".")
        return types.SimpleNamespace(**{part: found, "__name__": top})

    return load


def _quiet(*_: object, **__: object) -> None:
    """The code's prints go nowhere: only rows and requests leave."""


def _builtins(allowed: frozenset[str]) -> dict[str, object]:
    found = {name: cast(object, getattr(builtins, name)) for name in BUILTINS}
    return {
        **found,
        "__import__": _importer(allowed),
        "print": _quiet,
        "HttpError": HttpError,
    }


def _shut_in() -> bool:
    """Lower what the process may use, and leave the network where the kernel
    allows it. Returns whether the network is gone."""
    for limit, value in (
        (resource.RLIMIT_FSIZE, 0),
        (resource.RLIMIT_CORE, 0),
        (resource.RLIMIT_AS, MEMORY_BYTES),
    ):
        try:
            resource.setrlimit(limit, (value, value))
        except (ValueError, OSError):
            # The platform doesn't offer this limit; the others still hold.
            continue
    if sys.platform != "linux":
        return False
    import os

    try:
        os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
    except OSError:
        return False
    return True


def _trace(error: BaseException) -> str:
    """The traceback from the code's own frames, without this file's."""
    found = traceback.TracebackException.from_exception(error)
    frames = found.stack
    while frames and frames[0].filename != FILE:
        _ = frames.pop(0)
    return "".join(found.format())[-4000:]


def _rows(start: Mapping[str, object], http: Http) -> Iterable[object]:
    allowed = frozenset(cast(list[str], start["imports"]))
    scope: dict[str, object] = {"__builtins__": _builtins(allowed), "__name__": "pipe"}
    exec(compile(cast(str, start["code"]), FILE, "exec"), scope)
    function = cast(
        Callable[[Http, object], object], scope[cast(str, start["function"])]
    )
    found = function(http, start.get("since"))
    if not isinstance(found, Iterable):
        raise TypeError("A resource's function must yield its rows")
    return cast(Iterable[object], found)


def run(reader: IO[str], writer: IO[str]) -> None:
    """Call the function the first line names, and write its rows and how it
    ended. Whatever the code raises goes back as text for a person to read."""
    channel = Channel(reader, writer)

    def failed(_: object, error: BaseException, __: object) -> None:
        channel.send({"error": _trace(error)})

    sys.excepthook = failed
    channel.send({"ready": {"network": not _shut_in()}})
    start = channel.read()
    for item in _rows(start, Http(channel)):
        channel.emit(item)
    channel.flush()
    channel.send({"done": {"rows": channel.sent}})


if __name__ == "__main__":
    # The code's own prints never reach the pipe: only this file writes there.
    out = sys.stdout
    sys.stdout = sys.stderr
    run(sys.stdin, out)
