"""Run a pipe's Python function in a process of its own (ADR 0051).

``rows_of`` starts ``code_child`` with an empty environment and an empty
folder, tells it which function to call, and answers it over its standard
input and output. The child holds no key. Each request it asks for is sent
here, through the pipe's host-bound session with the pipe's sign-in, so the
code reaches only the pipe's hosts and a key leaves only inside a request to
one of them. Where the code names a setting as ``http.setting(<name>)``, the
value is filled in as the request is sent, and every response goes back with
the pipe's secrets replaced.

The child is killed when the caller stops reading, when it runs past
``Limits.seconds``, or when it asks for more than ``Limits.requests``. The
code never runs in this process.
"""

import base64
import json
import subprocess
import sys
import tempfile
import threading
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from typing import IO, cast

from dlt.sources.helpers.rest_client.utils import join_url
from requests import RequestException, Response, Session
from requests.auth import AuthBase

from analytics_ingestion.client_pipes import code_child
from analytics_ingestion.client_pipes.code_rules import ALLOWED_IMPORTS, CodeResource
from analytics_ingestion.client_pipes.pipe import Pipe
from analytics_ingestion.kit.redaction import redact, redact_bytes

CHILD = Path(code_child.__file__)
MAX_LINE_BYTES = 64 * 1024 * 1024
MAX_RESPONSE_BYTES = 20 * 1024 * 1024
REQUEST_SECONDS = 60
OPTIONS = frozenset({"params", "headers", "json", "data"})


class CodeFailed(Exception):
    """The pipe's code stopped; the message has every secret replaced."""


@dataclass(frozen=True)
class Limits:
    """How long one function may run and how many requests it may make."""

    seconds: float = 600
    requests: int = 5000


@dataclass(frozen=True)
class Sender:
    """Sends the code's requests: the pipe, its secrets and its session."""

    pipe: Pipe
    secrets: Mapping[str, str] = field(repr=False)
    session: Session
    auth: AuthBase | None = field(default=None, repr=False)
    limits: Limits = Limits()

    @cached_property
    def _hidden(self) -> list[str]:
        return self.pipe.private_values(self.secrets)

    @property
    def base_url(self) -> str:
        client = cast(Mapping[str, object], self.pipe.settings["client"])
        return str(client["base_url"])

    @property
    def headers(self) -> Mapping[str, str]:
        client = cast(Mapping[str, object], self.pipe.settings["client"])
        return cast(Mapping[str, str], client.get("headers") or {})

    def filled(self, value: object) -> object:
        """``value`` with each ``{setting: <name>}`` replaced by its secret."""
        if isinstance(value, dict):
            found = cast(dict[str, object], value)
            if set(found) == {"setting"}:
                name = found["setting"]
                if not isinstance(name, str) or name not in self.pipe.code_settings:
                    raise Refused(
                        f"python.settings doesn't list {name}, so the code may "
                        "not name it"
                    )
                return self.secrets[name]
            return {key: self.filled(item) for key, item in found.items()}
        if isinstance(value, list):
            return [self.filled(item) for item in cast(list[object], value)]
        return value

    def send(self, asked: Mapping[str, object]) -> Response:
        path, method = asked.get("path"), asked.get("method")
        if not isinstance(path, str) or not isinstance(method, str):
            raise Refused("A request needs a method and a path")
        if "://" in path and not path.startswith("https://"):
            raise Refused("A request's address must be https")
        options = {key: self.filled(asked[key]) for key in OPTIONS if key in asked}
        headers = cast(Mapping[str, str], options.pop("headers", None) or {})
        data = cast(Mapping[str, str] | str | None, options.get("data"))
        if "json" in options:
            data = json.dumps(options["json"])
            headers = {"Content-Type": "application/json", **headers}
        try:
            return self.session.request(
                method,
                path if path.startswith("https://") else join_url(self.base_url, path),
                headers={**self.headers, **headers},
                auth=self.auth,
                timeout=REQUEST_SECONDS,
                params=cast(Mapping[str, str] | None, options.get("params")),
                data=data,
            )
        except RequestException as error:
            raise Refused(str(error)) from None

    def answer(self, asked: Mapping[str, object]) -> Mapping[str, object]:
        """What goes back to the code for one request it asked for."""
        try:
            response = self.send(asked)
        except Refused as error:
            return {"refused": self.clean(str(error))}
        body = response.content
        if len(body) > MAX_RESPONSE_BYTES:
            return {"refused": f"The response is over {MAX_RESPONSE_BYTES} bytes"}
        found: dict[str, object] = {
            "status": response.status_code,
            "headers": {
                key: self.clean(value) for key, value in response.headers.items()
            },
        }
        if asked.get("binary") is True:
            found["base64"] = base64.b64encode(
                redact_bytes(body, self._hidden)
            ).decode()
        else:
            found["text"] = self.clean(response.text)
        return {"response": found}

    def clean(self, text: str) -> str:
        return redact(text, self._hidden)


class Refused(Exception):
    """A request that isn't sent; the code sees the reason."""


def _start(folder: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-I", "-S", "-B", str(CHILD), *sorted(ALLOWED_IMPORTS)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        env={},
        cwd=folder,
        text=True,
    )


def _read(reader: IO[str]) -> Mapping[str, object]:
    line = reader.readline(MAX_LINE_BYTES)
    if not line.endswith("\n"):
        raise CodeFailed(
            "The pipe's code stopped without finishing: it ran too long, used "
            "too much memory, or wrote a row that was too large"
        )
    found = cast(object, json.loads(line))
    if not isinstance(found, dict):
        raise CodeFailed("The pipe's code wrote something that isn't a message")
    return cast(Mapping[str, object], found)


def _write(writer: IO[str], message: Mapping[str, object]) -> None:
    try:
        _ = writer.write(json.dumps(message) + "\n")
        writer.flush()
    except BrokenPipeError:
        raise CodeFailed("The pipe's code stopped before it was answered") from None


def _batches(
    child: subprocess.Popen[str], sender: Sender
) -> Iterator[list[dict[str, object]]]:
    reader, writer = cast(IO[str], child.stdout), cast(IO[str], child.stdin)
    requests = 0
    while True:
        message = _read(reader)
        if "rows" in message:
            yield cast(list[dict[str, object]], message["rows"])
        elif "request" in message:
            requests += 1
            if requests > sender.limits.requests:
                raise CodeFailed(
                    f"The pipe's code asked for more than {sender.limits.requests} "
                    "requests"
                )
            asked = cast(Mapping[str, object], message["request"])
            _write(writer, sender.answer(asked))
        elif "error" in message:
            raise CodeFailed(sender.clean(str(message["error"])))
        elif "done" in message:
            return


def rows_of(
    resource: CodeResource, since: object, sender: Sender
) -> Iterator[list[dict[str, object]]]:
    """The rows ``resource``'s function yields, in batches, from its own
    process. ``since`` is the cursor's last value, or None."""
    with tempfile.TemporaryDirectory() as folder:
        child = _start(folder)
        stop = threading.Timer(sender.limits.seconds, child.kill)
        stop.start()
        try:
            if _read(cast(IO[str], child.stdout)).get("ready") is not True:
                raise CodeFailed("Python pipe isolation is unavailable on this worker")
            _write(
                cast(IO[str], child.stdin),
                {
                    "code": sender.pipe.python,
                    "function": resource.function,
                    "since": since,
                },
            )
            yield from _batches(child, sender)
        finally:
            stop.cancel()
            child.kill()
            _ = child.wait()
            for stream in (child.stdin, child.stdout):
                if stream is not None:
                    stream.close()
