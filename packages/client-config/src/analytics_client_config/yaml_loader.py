"""Load client.yaml before duplicate mapping keys can be overwritten."""

from typing import cast, override

import yaml
from yaml.error import MarkedYAMLError
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from analytics_client_config.reader import ConfigError


class _ConfigLoader(yaml.SafeLoader):
    """Leave dates as text so field readers name malformed dates in errors."""

    @override
    def get_single_node(self) -> Node | None:
        node = super().get_single_node()
        if node is not None:
            self.check_keys(node, "", set())
        return node

    def check_keys(self, node: Node, path: str, visited: set[Node]) -> None:
        # Aliases share nodes and can refer back to their parent.
        if node in visited:
            return
        visited.add(node)
        if isinstance(node, SequenceNode):
            for index, item in enumerate(cast(list[Node], node.value)):
                self.check_keys(item, f"{path}[{index}]", visited)
        elif isinstance(node, MappingNode):
            self.flatten_mapping(node)
            seen: set[str] = set()
            for key, value in cast(list[tuple[Node, Node]], node.value):
                if not isinstance(key, ScalarNode):
                    raise ConfigError(f"{path or 'file'} keys must be text")
                name = self.construct_scalar(key)
                child = f"{path}.{name}" if path else name
                if name in seen:
                    raise ConfigError(f"{child} is set twice")
                seen.add(name)
                self.check_keys(value, child, visited)


_ConfigLoader.add_constructor(
    "tag:yaml.org,2002:timestamp", _ConfigLoader.construct_scalar
)


def read_yaml(text: str, origin: str) -> object:
    try:
        return cast(object, yaml.load(text, Loader=_ConfigLoader))
    except ConfigError as error:
        raise ConfigError(f"{origin}: {error}") from None
    except yaml.YAMLError as error:
        location = ""
        if isinstance(error, MarkedYAMLError) and error.problem_mark:
            mark = error.problem_mark
            location = f" at line {mark.line + 1}, column {mark.column + 1}"
        raise ConfigError(f"{origin}: file is not valid YAML{location}") from None
