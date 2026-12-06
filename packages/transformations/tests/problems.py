"""Read a manifest rule's problems the way a test matches an error."""

from analytics_transformations.manifest_values import Problem


def messages(problems: list[Problem]) -> str:
    """Each problem's message on its own line, for ``re.search``."""
    return "\n".join(problem.message for problem in problems)
