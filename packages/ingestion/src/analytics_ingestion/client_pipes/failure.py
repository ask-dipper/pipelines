"""Say why a pipe's run failed, so a person can tell whose fault it is.

dlt reports a failed run as one exception wrapped around another: the step,
the resource, then what was raised. Its text opens with the step and ends
with the cause, and never holds what the API answered. ``explain`` walks that
chain and keeps the facts a person asks for first: the step, the resource,
and for a refused request its method, address, HTTP status and the start of
the response. A check and a load raise ``RunFailed`` with them, and their
jobs report them as the failure's metadata, which Dagster's API returns.

Every text has each secret value replaced. The response is what the API sent
to explain an error, cut short; it is never a row of data.
"""

from collections.abc import Iterator, Sequence
from dataclasses import asdict, dataclass

from dlt.extract.exceptions import ResourceExtractionError
from dlt.pipeline.exceptions import PipelineStepFailed
from requests import HTTPError, RequestException

from analytics_ingestion.client_pipes.pipe import redact

MAX_RESPONSE = 500
MAX_URL = 300
MAX_ERROR = 4000

# What a failure's metadata may hold, in the order a person reads it.
METADATA = ("step", "resource", "status", "url", "response", "error")


@dataclass(frozen=True)
class Reason:
    """Why a run failed. ``message`` says it in one line."""

    message: str
    error: str
    step: str | None = None
    resource: str | None = None
    status: int | None = None
    url: str | None = None
    response: str | None = None

    def metadata(self) -> dict[str, str | int]:
        found: dict[str, str | int | None] = asdict(self)
        return {
            key: value
            for key in METADATA
            if (value := found.get(key)) is not None and value != ""
        }


class RunFailed(Exception):
    """A pipe's run failed; ``reason`` holds why, with every secret replaced."""

    def __init__(self, reason: Reason) -> None:
        super().__init__(reason.message)
        self.reason: Reason = reason


def _chain(error: BaseException) -> Iterator[BaseException]:
    seen: set[int] = set()
    found: BaseException | None = error
    while found is not None and id(found) not in seen:
        seen.add(id(found))
        yield found
        found = found.__cause__ or found.__context__


def _excerpt(text: str, secrets: Sequence[str], most: int) -> str:
    """Replace secrets before shortening them or changing whitespace inside them."""
    line = " ".join(redact(text, secrets).split())
    return line if len(line) <= most else f"{line[:most]}…"


def _address(error: RequestException) -> str | None:
    """Where the request went. requests keeps an address as text or bytes."""
    url = error.request.url if error.request is not None else None
    if url is None and error.response is not None:
        url = error.response.url
    if isinstance(url, bytes):
        return url.decode(errors="replace")
    return url or None


def _refused(error: RequestException, secrets: Sequence[str]) -> Reason:
    """A request that failed: with an answer, or before any came."""
    response = error.response
    address = _address(error)
    url = None if address is None else _excerpt(address, secrets, MAX_URL)
    method = error.request.method if error.request is not None else None
    asked = f"{method or 'GET'} {url}" if url else "A request"
    if not isinstance(error, HTTPError) or response is None:
        return Reason(f"{asked} failed: {error}", str(error), url=url)
    said = _excerpt(response.text, secrets, MAX_RESPONSE)
    answered = f"HTTP {response.status_code} {response.reason or ''}".strip()
    message = f"{asked} answered {answered}."
    if said:
        message = f"{message} The response said: {said}"
    return Reason(
        message,
        str(error),
        status=response.status_code,
        url=url,
        response=said,
    )


def _cause(chain: Sequence[BaseException], secrets: Sequence[str]) -> Reason:
    for error in chain:
        if isinstance(error, RequestException):
            return _refused(error, secrets)
    last = chain[-1]
    return Reason(f"{type(last).__name__}: {last}", str(last))


def explain(error: PipelineStepFailed, secrets: Sequence[str]) -> Reason:
    """Why the run failed, from dlt's exception, with ``secrets`` replaced."""
    chain = list(_chain(error))
    cause = _cause(chain, secrets)
    resource = next(
        (
            found.pipe_name
            for found in chain
            if isinstance(found, ResourceExtractionError)
        ),
        None,
    )
    where = f"The {error.step} step failed"
    if resource:
        where = f"{where} on resource {resource}"

    message = _excerpt(cause.message, secrets, MAX_ERROR)
    return Reason(
        message=f"{redact(where, secrets)}. {message}",
        error=redact(str(error), secrets)[:MAX_ERROR],
        step=str(error.step),
        resource=redact(resource, secrets) if resource is not None else None,
        status=cause.status,
        url=cause.url,
        response=cause.response,
    )
