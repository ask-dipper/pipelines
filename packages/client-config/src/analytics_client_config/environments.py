"""The values of ``ANALYTICS_ENVIRONMENT``, listed once for every package.

``ci`` runs the offline checks on fixtures, so it loads no source and holds no
state: code that reads a source or its state takes ``RUNTIME_ENVIRONMENTS``.
``scripts/container-entrypoint.sh`` keeps its own copy, which
``scripts/test_environments.py`` holds equal to this one.
"""

ENVIRONMENTS = ("local", "ci", "development", "production")
RUNTIME_ENVIRONMENTS = tuple(name for name in ENVIRONMENTS if name != "ci")
