"""Find the error behind a failed dlt step.

dlt wraps whatever a source raises in its own exceptions, one around the
other. ``causes`` walks that chain once, and ``raising_cause`` re-raises a
source's own error in place of dlt's wrapper, so a caller handles the error
the source defines.
"""

from collections.abc import Generator, Iterator
from contextlib import contextmanager

from dlt.pipeline.exceptions import PipelineStepFailed


def causes(error: BaseException) -> Iterator[BaseException]:
    """``error``, then each error it was raised from or while handling, once."""
    seen: set[int] = set()
    found: BaseException | None = error
    while found is not None and id(found) not in seen:
        seen.add(id(found))
        yield found
        found = found.__cause__ or found.__context__


def cause_of[E: BaseException](error: BaseException, kind: type[E]) -> E | None:
    """The first error of ``kind`` in ``error``'s chain, or None."""
    return next((found for found in causes(error) if isinstance(found, kind)), None)


@contextmanager
def raising_cause(kind: type[BaseException]) -> Generator[None]:
    """Raise the ``kind`` error behind a failed dlt step in dlt's place. A
    step that failed for any other reason raises as it was."""
    try:
        yield
    except PipelineStepFailed as error:
        cause = cause_of(error, kind)
        if cause is None:
            raise
        raise cause from error
