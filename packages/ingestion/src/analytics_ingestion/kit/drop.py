"""Delete a dataset the toolkit wrote (ADR 0061).

The caller names what to delete; the toolkit works out the dataset from its
own definitions, so no relation or SQL comes from outside. Deleting what is
already gone does nothing and says so, so a drop is safe to repeat.
"""

import dlt
from dlt.common.destination import TDestinationReferenceArg
from dlt.destinations.exceptions import DatabaseException


class DropFailed(Exception):
    """The warehouse refused a drop; the message names no credential."""


def drop_dataset(destination: TDestinationReferenceArg, dataset: str) -> bool:
    """Drop ``dataset`` and everything in it at ``destination``; False when
    there was no such dataset."""
    client = dlt.dataset(destination, dataset).sql_client
    try:
        with client:
            if not client.has_dataset():
                return False
            client.drop_dataset()
    except DatabaseException as error:
        raise DropFailed(f"The warehouse refused to drop {dataset}: {error}") from None
    return True
