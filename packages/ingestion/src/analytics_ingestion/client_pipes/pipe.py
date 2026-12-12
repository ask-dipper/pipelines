"""A client's pipe: dlt REST API settings, parsed at the trust boundary.

A pipe file is YAML that a person or a tool such as Dipper writes into the
client repository, so it is outside data. It holds the hosts the pipe may
reach and dlt's REST API settings for the tool:

.. code-block:: yaml

    hosts: [api.example.com]
    client:
      base_url: https://api.example.com/v1/
      auth: {type: bearer, token: {setting: api_token}}
      paginator: {type: json_link, next_url_path: links.next}
    resource_defaults: {primary_key: id}
    resources:
      - name: tickets
        endpoint: {path: tickets, data_selector: data}

The rules keep a pipe's key with its hosts. A secret is never written in the
file: it names a value in the pipe's settings file as ``{setting: <name>}``,
and only the sign-in may name one. ``base_url`` uses HTTPS and one of the
hosts, and no other value may hold an address, so every request starts at a
listed host; ``HostBoundSession`` refuses any other, redirects included.

A resource may name a function in ``pipes/<pipe>.py`` instead of an endpoint
(``code_rules``); the code may name only the settings ``python.settings``
lists, and never holds their values.
"""

import base64
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import cast
from urllib.parse import quote, quote_plus, urlsplit

import yaml
from analytics_client_config import DEFAULT_REGISTRY
from analytics_client_config.pipes import NAME

from analytics_ingestion.client_pipes.code_rules import (
    CodeResource,
    PipeError,
    check_code,
    code_resource,
    code_settings,
    is_code_resource,
    mapping,
)

HOST = re.compile(r"(?=.{1,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
MAX_HOSTS = 10
MAX_RESOURCES = 50
# Headers that carry a sign-in, which belongs in client.auth with a setting.
SIGN_IN_HEADERS = frozenset({"authorization", "cookie", "proxy-authorization"})
TOP_KEYS = frozenset({"hosts", "client", "resource_defaults", "resources", "python"})
CLIENT_KEYS = frozenset({"base_url", "auth", "headers", "paginator"})
# Each sign-in dlt offers that a pipe may use, its secret fields, and its
# plain ones.
AUTH: Mapping[str, tuple[frozenset[str], frozenset[str]]] = {
    "bearer": (frozenset({"token"}), frozenset()),
    "api_key": (frozenset({"api_key"}), frozenset({"name", "location"})),
    "http_basic": (frozenset({"password"}), frozenset({"username"})),
}


@dataclass(frozen=True)
class Pipe:
    """A parsed pipe: its name, hosts and REST API settings with each secret
    still a ``{setting: ...}`` reference, and the resources its Python file
    yields. ``settings`` lists only the resources the settings describe."""

    name: str
    hosts: frozenset[str]
    settings: Mapping[str, object] = field(repr=False)
    code: tuple[CodeResource, ...] = ()
    code_settings: frozenset[str] = frozenset()
    python: str | None = field(default=None, repr=False)

    @property
    def secret_names(self) -> frozenset[str]:
        client = mapping(self.settings["client"], "client")
        if "auth" not in client:
            return self.code_settings
        auth = mapping(client["auth"], "auth")
        return self.code_settings | frozenset(
            _setting(value, f"client.auth.{key}")
            for key, value in auth.items()
            if key in AUTH[str(auth["type"])][0] or _is_setting(value)
        )

    def private_values(self, values: Mapping[str, str]) -> list[str]:
        """A Basic header carries the password in a reversible, combined value."""
        hidden = list(values.values())
        client = mapping(self.rest_api_config(values)["client"], "client")
        auth = mapping(client.get("auth", {}), "client.auth")
        if auth.get("type") == "http_basic":
            # dlt's HttpBasicAuth encodes both fields as one UTF-8 string.
            pair = f"{auth.get('username', '')}:{auth['password']}"
            hidden.append(base64.b64encode(pair.encode()).decode())
        return hidden

    def rest_api_config(self, values: Mapping[str, str]) -> dict[str, object]:
        """dlt's REST API settings with each secret filled in from ``values``."""
        client = dict(mapping(self.settings["client"], "client"))
        auth = mapping(client.get("auth"), "auth") if "auth" in client else None
        if auth is not None:
            client["auth"] = {
                key: values[_setting(value, key)] if _is_setting(value) else value
                for key, value in auth.items()
            }
        return {**self.settings, "client": client}


def _is_setting(value: object) -> bool:
    return isinstance(value, dict)


def _setting(value: object, where: str) -> str:
    found: Mapping[object, object] = (
        cast(dict[object, object], value) if isinstance(value, dict) else {}
    )
    name = found.get("setting")
    if (
        set(found) != {"setting"}
        or not isinstance(name, str)
        or not NAME.fullmatch(name)
    ):
        raise PipeError(f"{where} must be {{setting: <name>}}, never a literal secret")
    return name


def _hosts(value: object) -> frozenset[str]:
    hosts = cast(list[object], value) if isinstance(value, list) else []
    if not 1 <= len(hosts) <= MAX_HOSTS:
        raise PipeError(f"hosts must list 1 to {MAX_HOSTS} hosts")
    for host in hosts:
        if not isinstance(host, str) or not HOST.fullmatch(host):
            raise PipeError(
                "Each host must be a lowercase DNS name, such as api.example.com"
            )
    return frozenset(cast(list[str], hosts))


def _base_url(value: object, hosts: frozenset[str]) -> None:
    if not isinstance(value, str):
        raise PipeError("client.base_url must be an https address")
    parts = urlsplit(value)
    if parts.scheme != "https" or parts.username or parts.password or parts.port:
        raise PipeError("client.base_url must be an https address with no user or port")
    if parts.hostname not in hosts:
        raise PipeError("client.base_url must use one of hosts")


def _auth(value: object) -> None:
    auth = mapping(value, "client.auth")
    kind = auth.get("type")
    if not isinstance(kind, str) or kind not in AUTH:
        raise PipeError(f"client.auth.type must be one of {', '.join(sorted(AUTH))}")
    secret, plain = AUTH[kind]
    for key, found in auth.items():
        if key in secret:
            _ = _setting(found, f"client.auth.{key}")
        elif key in plain:
            if _is_setting(found):
                _ = _setting(found, f"client.auth.{key}")
            elif not isinstance(found, str):
                raise PipeError(f"client.auth.{key} must be text or a setting")
        elif key != "type":
            raise PipeError(f"client.auth.{key} is not a setting of {kind}")
    missing = secret - set(auth)
    if missing:
        raise PipeError(f"client.auth needs {', '.join(sorted(missing))}")


def _headers(value: object) -> None:
    if value is None:
        return
    for key, found in mapping(value, "client.headers").items():
        if key.lower() in SIGN_IN_HEADERS:
            raise PipeError(f"client.headers may not set {key}; use client.auth")
        if not isinstance(found, str):
            raise PipeError(f"client.headers.{key} must be text")


def _no_addresses(value: object, where: str) -> None:
    """Refuse addresses and setting references outside the sign-in."""
    if isinstance(value, str):
        if "://" in value or value.startswith("//"):
            raise PipeError(
                f"{where} may not hold an address; use a path under base_url"
            )
    elif isinstance(value, dict):
        for key, item in cast(dict[object, object], value).items():
            if key == "setting":
                raise PipeError(f"{where}: only client.auth may name a setting")
            _no_addresses(item, f"{where}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(cast(list[object], value)):
            _no_addresses(item, f"{where}[{index}]")


def _resources(value: object) -> tuple[list[object], tuple[CodeResource, ...]]:
    """The resources the settings describe, and those a function yields."""
    resources = cast(list[object], value) if isinstance(value, list) else []
    if not 1 <= len(resources) <= MAX_RESOURCES:
        raise PipeError(f"resources must list 1 to {MAX_RESOURCES} resources")
    described: list[object] = []
    coded: list[CodeResource] = []
    names: list[str] = []
    for index, item in enumerate(resources):
        if is_code_resource(item):
            coded.append(code_resource(item, f"resources[{index}]"))
            names.append(coded[-1].name)
            continue
        name = item if isinstance(item, str) else mapping(item, "resource").get("name")
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise PipeError(
                f"resources[{index}] needs a name of lowercase letters, digits "
                "and underscores"
            )
        described.append(item)
        names.append(name)
    if len(set(names)) != len(names):
        raise PipeError("Two resources share a name")
    return described, tuple(coded)


def _code(name: str, text: str | None, coded: Sequence[CodeResource]) -> None:
    """The Python file is there exactly when a resource names a function."""
    if not coded:
        if text is not None:
            raise PipeError(f"{name}.py is there, but no resource names a function")
        return
    if text is None:
        raise PipeError(f"A resource names a Python function, so add {name}.py")
    check_code(f"{name}.py", text, [resource.function for resource in coded])


def parse_pipe(name: str, text: str, python: str | None = None) -> Pipe:
    """Parse and check pipe ``name`` from its file's text, and its Python
    file's where it has one."""
    if not NAME.fullmatch(name):
        raise PipeError("A pipe's name is lowercase letters, digits and underscores")
    if DEFAULT_REGISTRY.claims(name):
        raise PipeError(
            f"{name} is a toolkit source or connection's name; name the pipe "
            "something else"
        )
    try:
        loaded = cast(object, yaml.safe_load(text))
    except yaml.YAMLError:
        raise PipeError(f"{name}.yaml is not valid YAML") from None
    settings = mapping(loaded, f"{name}.yaml")
    unknown = set(settings) - TOP_KEYS
    if unknown:
        raise PipeError(f"{name}.yaml may not set {', '.join(sorted(unknown))}")
    hosts = _hosts(settings.get("hosts"))
    client = mapping(settings.get("client"), "client")
    if set(client) - CLIENT_KEYS:
        raise PipeError(f"client may set only {', '.join(sorted(CLIENT_KEYS))}")
    _base_url(client.get("base_url"), hosts)
    if "auth" in client:
        _auth(client["auth"])
    _headers(client.get("headers"))
    for key in ("headers", "paginator"):
        _no_addresses(client.get(key), f"client.{key}")
    _no_addresses(settings.get("resource_defaults"), "resource_defaults")
    _no_addresses(settings.get("resources"), "resources")
    described, coded = _resources(settings.get("resources"))
    _code(name, python, coded)
    named = code_settings(settings.get("python"))
    if named and not coded:
        raise PipeError("python.settings needs a resource that names a function")
    body = {
        key: value
        for key, value in settings.items()
        if key not in ("hosts", "python", "resources")
    }
    return Pipe(
        name,
        hosts,
        {**body, "resources": described},
        code=coded,
        code_settings=named,
        python=python,
    )


def secret_values(pipe: Pipe, values: Mapping[str, object]) -> dict[str, str]:
    """The pipe's secrets from its settings file's ``values``."""
    found: dict[str, str] = {}
    for key in sorted(pipe.secret_names):
        value = values.get(key)
        if not isinstance(value, str) or not value.strip():
            raise PipeError(f"{pipe.name}.json must set {key} to a nonempty string")
        found[key] = value
    return found


def _spellings(secrets: Sequence[str]) -> list[str]:
    """Raw, JSON, URL and form spellings, replacing the longest match first."""
    found = {
        spelling
        for secret in secrets
        for spelling in (
            secret,
            json.dumps(secret)[1:-1],
            json.dumps(secret, ensure_ascii=False)[1:-1],
            quote(secret),
            quote(secret, safe=""),
            quote_plus(secret),
        )
    }
    return sorted(found, key=len, reverse=True)


def redact(text: str, secrets: Sequence[str]) -> str:
    """``text`` with every secret replaced, also where a URL quotes it."""
    for spelling in _spellings(secrets):
        text = text.replace(spelling, "***")
    return text


def redact_bytes(body: bytes, secrets: Sequence[str]) -> bytes:
    """``body`` with every secret's UTF-8 spellings replaced, for a response
    read as bytes."""
    for spelling in _spellings(secrets):
        body = body.replace(spelling.encode(), b"***")
    return body
