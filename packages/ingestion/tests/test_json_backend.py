"""The installed dlt reader keeps access to existing state without loading orjson."""

import sys
from decimal import Decimal

from dlt.common.json import json


def test_dlt_reads_previous_typed_json_without_orjson() -> None:
    """Exercise both directions with a decimal written by the previous image."""
    saved = '{"amount":"\uf026129.00","active":true,"id":12345}'
    record = {"amount": Decimal("129.00"), "active": True, "id": 12345}
    assert json.typed_loads(saved) == record
    assert json.typed_loads(json.typed_dumps(record)) == record
    assert sys.modules.get("orjson") is None
