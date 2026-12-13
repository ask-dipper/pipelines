"""The dlt source for a client's pipe: what its settings describe, and what
its Python yields.

Every request goes through one session bound to the pipe's hosts, whether
dlt's REST API source makes it or the pipe's code asks for it (``code_run``).
"""

from collections.abc import Iterator, Mapping
from typing import cast

import dlt
from dlt.common.schema.typing import TWriteDisposition
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.config_setup import create_auth
from dlt.sources.rest_api.typing import AuthConfig, RESTAPIConfig

from analytics_ingestion.client_pipes.code_rules import CodeResource
from analytics_ingestion.client_pipes.code_run import Limits, Sender, rows_of
from analytics_ingestion.client_pipes.hosts import bound_session
from analytics_ingestion.client_pipes.pipe import Pipe, secret_values
from analytics_ingestion.kit.runtime import read_settings

Rows = Iterator[list[dict[str, object]]]


def read_secrets(env: Mapping[str, str], pipe: Pipe) -> dict[str, str]:
    """The pipe's secrets from its settings file, ``<pipe>.json``. A pipe
    that names none needs no file."""
    if not pipe.secret_names:
        return {}
    return secret_values(pipe, read_settings(env, pipe.name, pipe_hosts=pipe.hosts))


def _described(pipe: Pipe, values: Mapping[str, str]) -> list[DltResource]:
    """The resources dlt's REST API source makes from the pipe's settings."""
    settings = pipe.rest_api_config(values)
    if not settings["resources"]:
        return []
    client = settings["client"]
    if not isinstance(client, dict):
        raise TypeError("client must be a mapping")
    body: dict[str, object] = {
        **settings,
        "client": {
            **cast(dict[str, object], client),
            "session": bound_session(pipe.hosts),
        },
    }
    # parse_pipe admits only keys RESTAPIConfig names; dlt checks their values
    # when it builds the resources.
    return rest_api_resources(cast(RESTAPIConfig, body))


def sender_for(pipe: Pipe, values: Mapping[str, str], limits: Limits) -> Sender:
    """What sends the code's requests: the pipe's session and its sign-in."""
    client = cast(Mapping[str, object], pipe.rest_api_config(values)["client"])
    auth = create_auth(cast(AuthConfig, client["auth"])) if "auth" in client else None
    return Sender(pipe, values, bound_session(pipe.hosts), auth, limits)


def _coded(resource: CodeResource, sender: Sender) -> DltResource:
    """A dlt resource whose rows come from the pipe's code, in its process."""
    path = resource.cursor_path
    cursor = (
        None
        if path is None
        else dlt.sources.incremental[str | int | float](
            path, initial_value=resource.initial_value
        )
    )

    def rows(since: dlt.sources.incremental[str | int | float] | None = cursor) -> Rows:
        yield from rows_of(
            resource, None if since is None else since.last_value, sender
        )

    return dlt.resource(
        rows,
        name=resource.name,
        primary_key=list(resource.primary_key),
        write_disposition=cast(TWriteDisposition, resource.write_disposition),
    )


def pipe_source(
    pipe: Pipe, secrets: Mapping[str, str], limits: Limits | None = None
) -> DltSource:
    """The pipe's dlt source, with each secret filled in from ``secrets``."""
    sender = sender_for(pipe, secrets, limits or Limits())
    resources = [
        *_described(pipe, secrets),
        *(_coded(resource, sender) for resource in pipe.code),
    ]

    @dlt.source(name=pipe.name)
    def source() -> list[DltResource]:
        return resources

    return source()
