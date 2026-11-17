"""Settings for every test of this package, loaded before tests/conftest.py."""

import os
import time

# Each client has its own reporting time zone, so tests run in one with
# daylight saving time rather than UTC. Set before any test module imports.
os.environ["TZ"] = "America/New_York"
time.tzset()
