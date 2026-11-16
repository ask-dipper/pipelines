"""A sleeper that returns at once, so retry paths run without waiting."""


def no_sleep(_seconds: float) -> None:
    return None
