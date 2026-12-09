"""Each settings file a person fills in from a form, as its loader reads it
(ADR 0047)."""

import pytest

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import default_registry
from tests.source_environment import SETTINGS

FORMS = default_registry().forms

KEY = SettingsFile(
    "fixture",
    ("api.example.com",),
    (
        Field("api_key", "API key", "The key.", pattern=r"pk_.+", rule="a pk_ key"),
        Field("account", "Account", "The account.", secret=False, required=False),
        Field("service_account", "Key file", "The key file.", kind="json"),
    ),
)


def test_a_form_declares_every_field_its_loader_is_tested_with() -> None:
    """The settings the loaders' tests load with hold every required field
    and nothing the form leaves out."""
    for name, settings in SETTINGS.items():
        form = FORMS.get(name)
        if form is None:
            continue
        declared = {field.name for field in form.fields}
        required = {field.name for field in form.fields if field.required}
        assert required <= settings.keys() <= declared, name


def test_parse_keeps_declared_values_and_skips_an_unset_optional_one() -> None:
    values = KEY.parse(
        {"api_key": "pk_1", "service_account": {"type": "x"}, "other": "y"}
    )
    assert values == {"api_key": "pk_1", "service_account": {"type": "x"}}


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        ({"service_account": {}}, "fixture.json must set api_key to a nonempty string"),
        (
            {"api_key": "sk_1", "service_account": {}},
            "fixture.json api_key must be a pk_ key",
        ),
        (
            {"api_key": "pk_1", "service_account": "{}"},
            "fixture.json must set service_account to a JSON object",
        ),
        (
            {"api_key": "pk_1", "account": "", "service_account": {}},
            "fixture.json must set account to a nonempty string",
        ),
    ],
)
def test_parse_names_the_field_never_its_value(
    settings: dict[str, object], error: str
) -> None:
    with pytest.raises(ValueError) as raised:
        _ = KEY.parse(settings)
    assert str(raised.value) == error


def test_every_form_sends_its_values_to_named_hosts() -> None:
    for form in FORMS.values():
        assert form.hosts, form.name
        assert all(field.label and field.description for field in form.fields)
