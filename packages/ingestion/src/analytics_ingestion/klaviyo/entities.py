"""The Klaviyo entities a sweep reads in full, and the columns each keeps.

Nested objects, such as a campaign's ``definition``, are single JSON columns:
Klaviyo shapes them by channel and builder, and staging reads what it needs.
"""

from analytics_ingestion.klaviyo.api import Entity, Field, Parent, Relationship

CREATED = Field("created", "timestamp", "When the record was created in Klaviyo.")
UPDATED = Field("updated", "timestamp", "When Klaviyo last updated the record.")
NAME = Field("name", "text", "Name shown in Klaviyo.")
JOINED = Field(
    "joined_group_at",
    "timestamp",
    "When the profile most recently joined the list or segment.",
)
MEMBER_PARAMS = (("page[size]", "100"),)

ENTITIES: tuple[Entity, ...] = (
    Entity(
        table="account",
        path="accounts",
        type="account",
        description="The Klaviyo account the API key belongs to.",
        fields=(
            Field("test_account", "bool", "Whether this is a Klaviyo test account."),
            Field(
                "contact_information",
                "json",
                "Sender name and email, organization name, street address and "
                "website, as Klaviyo returns them.",
            ),
            Field("industry", "text", "Industry the business selected in Klaviyo."),
            Field(
                "timezone",
                "text",
                "IANA time zone Klaviyo uses to display the account's dates.",
            ),
            Field(
                "preferred_currency",
                "text",
                "Currency of the account's currency-based metrics.",
            ),
            Field(
                "public_api_key",
                "text",
                "Public key (site id) for client-side calls; not a secret.",
            ),
            Field("locale", "text", "Locale for the account's region and language."),
        ),
    ),
    Entity(
        table="metrics",
        path="metrics",
        type="metric",
        description="Event types (metrics), such as Opened Email or Placed Order.",
        fields=(
            Field("name", "text", "Metric name, such as Opened Email."),
            CREATED,
            UPDATED,
            Field(
                "integration",
                "json",
                "The integration that sends the metric's events, such as Shopify "
                "or Klaviyo itself; null for custom API metrics.",
            ),
        ),
    ),
    Entity(
        table="custom_metrics",
        path="custom-metrics",
        type="custom-metric",
        description="Custom metrics: named combinations of metrics.",
        fields=(
            Field("name", "text", "Custom metric name, unique in the account."),
            CREATED,
            UPDATED,
            Field(
                "definition",
                "json",
                "Aggregation method and metric groups, with their metric ids and "
                "filters.",
            ),
        ),
    ),
    Entity(
        table="mapped_metrics",
        path="mapped-metrics",
        type="mapped-metric",
        description=(
            "Klaviyo's built-in metric roles, such as revenue, and the metric or "
            "custom metric mapped to each."
        ),
        fields=(Field("updated", "timestamp", "When the mapping last changed."),),
        relationships=(
            Relationship(
                "metric_id", "metric", "metric", "Mapped metric id; null if none."
            ),
            Relationship(
                "custom_metric_id",
                "custom-metric",
                "custom-metric",
                "Mapped custom metric id; null if none.",
            ),
        ),
    ),
    Entity(
        table="campaigns",
        path="campaigns",
        type="campaign",
        description="Campaigns of every channel, archived ones included.",
        fields=(
            Field("created_at", "timestamp", "When the campaign was created."),
            Field("updated_at", "timestamp", "When the campaign was last updated."),
            Field(
                "definition",
                "json",
                "Name, builder, archived flag, description and send settings, as "
                "Klaviyo returns them.",
            ),
        ),
    ),
    Entity(
        table="campaign_messages",
        path="campaigns/{parent}/campaign-messages",
        type="campaign-message",
        description="The messages of each campaign, one per channel and variation.",
        parent=Parent("campaigns", "campaign_id", "Campaign the message belongs to."),
        fields=(
            CREATED,
            UPDATED,
            Field(
                "definition",
                "json",
                "Name, status, send and tracking options and A/B test settings, "
                "as Klaviyo returns them.",
            ),
        ),
    ),
    Entity(
        table="flows",
        path="flows",
        type="flow",
        description="Flows (automations), archived ones included.",
        fields=(
            NAME,
            Field("status", "text", "Flow status, such as live, manual or draft."),
            Field("archived", "bool", "Whether the flow is archived."),
            CREATED,
            UPDATED,
            Field(
                "trigger_type",
                "text",
                "What starts the flow, such as Metric or Added to List.",
            ),
        ),
    ),
    Entity(
        table="flow_actions",
        path="flows/{parent}/flow-actions",
        type="flow-action",
        description="The steps of each flow: sends, delays, splits and updates.",
        parent=Parent("flows", "flow_id", "Flow the action belongs to."),
        fields=(
            CREATED,
            UPDATED,
            Field(
                "definition",
                "json",
                "Action type, settings and links to the next actions, as Klaviyo "
                "returns them.",
            ),
        ),
    ),
    Entity(
        table="flow_messages",
        path="flow-actions/{parent}/flow-messages",
        type="flow-message",
        description="The messages a flow's send actions send.",
        parent=Parent(
            "flow_actions", "flow_action_id", "Flow action that sends the message."
        ),
        fields=(
            Field("channel", "text", "Channel, such as email, sms or push."),
            CREATED,
            UPDATED,
            Field(
                "definition",
                "json",
                "Name, content settings and sender, as Klaviyo returns them.",
            ),
        ),
    ),
    Entity(
        table="lists",
        path="lists",
        type="list",
        description="Lists: profiles added by sign-up, import or API.",
        fields=(
            NAME,
            CREATED,
            UPDATED,
            Field(
                "opt_in_process",
                "text",
                "double_opt_in or single_opt_in.",
            ),
        ),
    ),
    Entity(
        table="segments",
        path="segments",
        type="segment",
        description="Segments: profiles that match a definition.",
        fields=(
            NAME,
            Field("definition", "json", "Conditions a profile must meet."),
            CREATED,
            UPDATED,
            Field(
                "is_active",
                "bool",
                "Whether Klaviyo keeps the segment's membership up to date.",
            ),
            Field("is_processing", "bool", "Whether membership is being rebuilt."),
            Field("is_starred", "bool", "Whether the segment is starred in Klaviyo."),
        ),
    ),
    Entity(
        table="list_members",
        path="lists/{parent}/profiles",
        type="profile",
        description="Profiles on each list, read in full every sweep.",
        parent=Parent("lists", "list_id", "List the profile is on."),
        id_column="profile_id",
        fields=(JOINED,),
        params_extra=MEMBER_PARAMS,
    ),
    Entity(
        table="segment_members",
        path="segments/{parent}/profiles",
        type="profile",
        description="Profiles in each segment, read in full every sweep.",
        parent=Parent("segments", "segment_id", "Segment the profile is in."),
        id_column="profile_id",
        fields=(JOINED,),
        params_extra=MEMBER_PARAMS,
    ),
)
