"""The settings files a person may fill in from a form (ADR 0047).

Derived from each connector's ``source_declaration.py`` (ADR 0070).
"""

from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.registry import default_registry

# Every form, by settings file name.
FORMS: dict[str, SettingsFile] = default_registry().forms
