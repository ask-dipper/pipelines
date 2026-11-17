import time


def test_tests_run_in_a_time_zone_with_daylight_saving_time() -> None:
    # conftest.py sets this zone; without zone data it would silently be UTC.
    assert time.tzname == ("EST", "EDT")
