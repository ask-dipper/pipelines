"""Keep the committed staging-forms record equal to ingestion's declaration.

``scripts/staging_agreement.py`` compares ``fixtures/staging_forms.json`` with
transformations' ``staging_connections.json`` without importing either package.
"""

import json
import os
from pathlib import Path

from analytics_ingestion.source_data import SHARED_STAGING

SNAPSHOT = Path(__file__).parent / "fixtures" / "staging_forms.json"


def test_staging_forms_record_matches_shared_staging() -> None:
    expected = json.dumps({"shared_staging": sorted(SHARED_STAGING)}, indent=2) + "\n"
    if os.environ.get("UPDATE_STAGING_FORMS"):
        _ = SNAPSHOT.write_text(expected)
    assert SNAPSHOT.is_file(), "No staging_forms.json record"
    assert SNAPSHOT.read_text() == expected
