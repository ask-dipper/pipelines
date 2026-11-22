"""The error a pipe file raises when it breaks a rule."""


class PipeError(ValueError):
    """The pipe file breaks a rule; the message names the rule and the place,
    never a value from the settings file."""
