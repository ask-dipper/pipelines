"""The dlt source of a parsed pipe, and the secrets its sign-in names.

``pipe_source`` builds dlt's REST API source from the pipe's settings with
each secret filled in, on a session that sends requests only to the pipe's
hosts. A check and a load both read through it, so both hold the same rules.
"""

from collections.abc import Mapping
from typing import cast

from dlt.extract.source import DltSource
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.client_pipes.hosts import bound_session
from analytics_ingestion.client_pipes.pipe import Pipe, secret_values
from analytics_ingestion.kit.runtime import read_settings


def read_secrets(env: Mapping[str, str], pipe: Pipe) -> dict[str, str]:
    """The pipe's secrets from its settings file, ``<pipe>.json``. A pipe
    whose sign-in names none needs no file."""
    if not pipe.secret_names:
        return {}
    return secret_values(pipe, read_settings(env, pipe.name))


def pipe_source(pipe: Pipe, secrets: Mapping[str, str]) -> DltSource:
    """dlt's REST API source for ``pipe``, named after it and bound to its
    hosts."""
    settings = pipe.rest_api_config(secrets)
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
    # when it builds the source.
    return rest_api_source(cast(RESTAPIConfig, body), name=pipe.name)
