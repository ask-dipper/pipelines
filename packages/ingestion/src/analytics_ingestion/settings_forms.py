"""The settings files a person may fill in from a form (ADR 0047).

One declaration per file, which its loader reads through. Which BigQuery and
Snowflake tables and which sheet tabs to read are in client.yaml, so their
files hold only how to sign in (ADR 0049).
"""

from analytics_ingestion.kit.settings_file import Field, SettingsFile

_DIGITS = r"[0-9]+"
_GOOGLE_TOKEN_HOST = "oauth2.googleapis.com"


def _service_account(what: str) -> Field:
    return Field(
        "service_account",
        "Service account key",
        f"The JSON key of a Google service account that may read {what}.",
        kind="json",
    )


# One file per connection: bigquery_<connection>.json.
BIGQUERY = SettingsFile(
    "bigquery_<connection>",
    ("bigquery.googleapis.com", _GOOGLE_TOKEN_HOST),
    (_service_account("the connection's dataset and run query jobs"),),
)

FAIRING = SettingsFile(
    "fairing",
    ("app.fairing.co",),
    (Field("api_key", "API key", "A Fairing API key, from Settings > API."),),
)

GA4 = SettingsFile(
    "ga4",
    ("analyticsdata.googleapis.com", _GOOGLE_TOKEN_HOST),
    (
        Field(
            "property_id",
            "Property ID",
            "The GA4 property's numeric ID, from Admin > Property details.",
            secret=False,
            pattern=_DIGITS,
            rule="the numeric property ID, not a measurement ID such as G-XXXX",
        ),
        _service_account("the property's reports"),
    ),
)

_ADS_ACCOUNT = r"[0-9]{10}"
_ADS_RULE = "the 10-digit account ID without dashes"

GOOGLE_ADS = SettingsFile(
    "google_ads",
    ("googleads.googleapis.com", _GOOGLE_TOKEN_HOST),
    (
        Field(
            "customer_id",
            "Account ID",
            "The Ads account to load, 10 digits without dashes.",
            secret=False,
            pattern=_ADS_ACCOUNT,
            rule=_ADS_RULE,
        ),
        Field(
            "login_customer_id",
            "Manager account ID",
            "The manager account the service account signs in through, when it "
            "reaches the account that way. 10 digits without dashes.",
            secret=False,
            required=False,
            pattern=_ADS_ACCOUNT,
            rule=_ADS_RULE,
        ),
        _service_account("the Ads account"),
    ),
)

GOOGLE_SEARCH_CONSOLE = SettingsFile(
    "google_search_console",
    ("www.googleapis.com", _GOOGLE_TOKEN_HOST),
    (
        Field(
            "site_url",
            "Property",
            "The Search Console property: sc-domain:example.com for a domain "
            "property, or a URL prefix ending in /, such as https://www.example.com/.",
            secret=False,
            pattern=r"sc-domain:[a-z0-9.-]+|https?://\S+/",
            rule="sc-domain:<domain> or a URL prefix ending in /",
        ),
        _service_account("the property, added as a user in Search Console"),
    ),
)

# One file per connection: google_sheets_<connection>.json.
GOOGLE_SHEETS = SettingsFile(
    "google_sheets_<connection>",
    ("sheets.googleapis.com", _GOOGLE_TOKEN_HOST),
    (_service_account("the spreadsheets, shared with its email address"),),
)

GORGIAS = SettingsFile(
    "gorgias",
    ("{domain}",),
    (
        Field(
            "domain",
            "Helpdesk domain",
            "The helpdesk's gorgias.com domain, such as example.gorgias.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.gorgias\.com",
            rule="<account>.gorgias.com",
        ),
        Field(
            "email",
            "Account email",
            "The email address of the Gorgias user the API key belongs to.",
            secret=False,
        ),
        Field(
            "api_key",
            "API key",
            "A REST API key, from Settings > REST API in Gorgias.",
        ),
    ),
)

IMPACT_RADIUS = SettingsFile(
    "impact_radius",
    ("api.impact.com",),
    (
        Field(
            "account_sid",
            "Account SID",
            "The advertiser account SID, from Settings > API.",
            secret=False,
        ),
        Field("auth_token", "Auth token", "The account's API auth token."),
        Field(
            "campaign_id",
            "Campaign ID",
            "The numeric ID of the campaign (program) to load actions for.",
            secret=False,
            pattern=_DIGITS,
            rule="a numeric string",
        ),
    ),
)

KLAVIYO = SettingsFile(
    "klaviyo",
    ("a.klaviyo.com",),
    (
        Field(
            "api_key",
            "Private API key",
            "A private API key with read access, from Settings > API keys.",
            pattern=r"pk_.+",
            rule="a private API key (pk_...)",
        ),
        Field(
            "conversion_metric_id",
            "Conversion metric ID",
            "The metric campaign and flow reports count as a conversion, and "
            "whose events' profiles load. Leave it out to use the account's one "
            "metric named Placed Order.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+",
            rule="a Klaviyo metric id",
        ),
        Field(
            "excluded_metric_ids",
            "Excluded metric IDs",
            "Metrics whose events are not loaded, comma-separated, such as a "
            "bulk sync. Leave it out to load every event.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo metric ids separated by commas",
        ),
        Field(
            "excluded_list_ids",
            "Excluded list IDs",
            "Lists whose members are not loaded, comma-separated, such as a "
            "list of every subscriber. The lists themselves still load. "
            "Leave it out to load every list's members.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo list ids separated by commas",
        ),
    ),
)

LOOP_RETURNS = SettingsFile(
    "loop_returns",
    ("api.loopreturns.com",),
    (
        Field(
            "api_key",
            "API key",
            "A Loop API key with the Returns scope, from Developers > API keys.",
        ),
    ),
)

META_ADS = SettingsFile(
    "meta_ads",
    ("graph.facebook.com",),
    (
        Field(
            "access_token",
            "Access token",
            "A system user's access token with ads_read on the ad account.",
        ),
        Field(
            "ad_account_id",
            "Ad account ID",
            "The ad account to load, such as act_1234.",
            secret=False,
            pattern=r"act_[0-9]+",
            rule="an ad account ID like act_1234",
        ),
    ),
)

_UUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"

NORTHBEAM = SettingsFile(
    "northbeam",
    ("api.northbeam.io", "storage.googleapis.com"),
    (
        Field("api_key", "API key", "A Northbeam API key, from Settings > API Keys."),
        Field(
            "client_id",
            "Client ID",
            "The account's Data-Client-ID, shown beside the API key.",
        ),
    ),
)

OKENDO = SettingsFile(
    "okendo",
    ("api.okendo.io",),
    (
        Field(
            "user_id",
            "Okendo user ID",
            "The store's Okendo user ID, from Settings > Integrations > API in Okendo.",
            secret=False,
            pattern=_UUID,
            rule="a UUID such as 123e4567-e89b-12d3-a456-426614174000",
        ),
        Field(
            "api_key",
            "API key",
            "The 32-character Merchant REST API key from the same page.",
        ),
    ),
)

ROSTER = SettingsFile(
    "roster",
    ("api.getroster.com",),
    (Field("api_token", "API token", "A Roster API token."),),
)

SHOPIFY = SettingsFile(
    "shopify",
    ("{shop_domain}",),
    (
        Field(
            "shop_domain",
            "Store domain",
            "The store's myshopify.com domain, such as example.myshopify.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.myshopify\.com",
            rule="<shop>.myshopify.com",
        ),
        Field(
            "access_token",
            "Admin API access token",
            "The Admin API access token of a custom app with read scopes.",
            pattern=r".{20,}",
            rule="an Admin API access token",
        ),
    ),
)

# One file per connection: snowflake_<connection>.json. Snowflake requires key
# pairs, not passwords, for service users.
SNOWFLAKE = SettingsFile(
    "snowflake_<connection>",
    ("{account}.snowflakecomputing.com",),
    (
        Field(
            "account",
            "Account identifier",
            "The account that holds the database or share, such as myorg-myaccount.",
            secret=False,
            pattern=r"[A-Za-z0-9][A-Za-z0-9_.-]*",
            rule="an account identifier such as myorg-myaccount, not a URL",
        ),
        Field("user", "User", "The service user that reads.", secret=False),
        Field(
            "role",
            "Role",
            "The role that may read the tables and use the warehouse.",
            secret=False,
        ),
        Field(
            "private_key",
            "Private key",
            "The user's private key in PEM, from -----BEGIN to -----END.",
            pattern=r"(?s)\s*-----BEGIN [A-Z ]*PRIVATE KEY-----.+"
            r"-----END [A-Z ]*PRIVATE KEY-----\s*",
            rule="a PEM private key",
        ),
        Field(
            "private_key_passphrase",
            "Private key passphrase",
            "The passphrase of an encrypted private key; leave it out otherwise.",
            required=False,
        ),
    ),
)

TIKTOK_ADS = SettingsFile(
    "tiktok_ads",
    ("business-api.tiktok.com",),
    (
        Field(
            "access_token",
            "Access token",
            "A TikTok for Business access token that may read the advertiser.",
        ),
        Field(
            "advertiser_id",
            "Advertiser ID",
            "The numeric advertiser account ID.",
            secret=False,
            pattern=_DIGITS,
            rule="a numeric string",
        ),
    ),
)

POSTSCRIPT = SettingsFile(
    "postscript",
    ("api.postscript.io",),
    (
        Field(
            "api_key",
            "Private API key",
            "The shop's Postscript private API key, sk_..., from Settings > API.",
        ),
    ),
)

RIVO = SettingsFile(
    "rivo",
    ("developer-api.rivo.io",),
    (
        Field(
            "api_key",
            "REST API key",
            "The shop's Rivo REST API key, from Rivo's Integrations page.",
        ),
    ),
)

# One file per connection: veracore_<connection>.json, one VeraCore system.
VERACORE = SettingsFile(
    "veracore_<connection>",
    ("{host}",),
    (
        Field(
            "host",
            "VeraCore host",
            "The VeraCore system's host name, such as rhu123.veracore.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.veracore\.com",
            rule="<system>.veracore.com",
        ),
        Field(
            "username",
            "Web service user",
            "A VeraCore web service user, from PMA Web Service User Setup.",
            secret=False,
        ),
        Field("password", "Password", "The web service user's password."),
        Field(
            "system_id",
            "OMS system ID",
            "The six-character ID of the OMS the user signs in to.",
            secret=False,
            pattern=r"[A-Za-z0-9]{6}",
            rule="a six-character system ID",
        ),
    ),
)

# Every form, by settings file name.
FORMS: dict[str, SettingsFile] = {
    form.name: form
    for form in (
        BIGQUERY,
        FAIRING,
        GA4,
        GOOGLE_ADS,
        GOOGLE_SEARCH_CONSOLE,
        GOOGLE_SHEETS,
        GORGIAS,
        IMPACT_RADIUS,
        KLAVIYO,
        LOOP_RETURNS,
        META_ADS,
        NORTHBEAM,
        OKENDO,
        POSTSCRIPT,
        RIVO,
        ROSTER,
        SHOPIFY,
        SNOWFLAKE,
        TIKTOK_ADS,
        VERACORE,
    )
}
