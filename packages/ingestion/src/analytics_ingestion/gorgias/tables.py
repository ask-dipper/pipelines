"""The raw Gorgias tables: their endpoints, columns and row shape.

Each table keeps only the columns declared here, so a field Gorgias adds is
ignored until it is declared. A column reads one field of the record, or a
field of an object in it: ``customer__id`` is ``customer.id``. Values keep
Gorgias's JSON types; times are UTC. A list or an object Gorgias shapes by
channel or integration stays one JSON column, and staging reads what it
needs. Every row carries ``_synced_at``, when the read that returned it
began.

Message bodies are kept as text only: the HTML copies, headers and
signatures are not loaded. An event keeps only the details staging uses,
not its whole ``data``: a ticket-merged event's carries the merged ticket
and its customer in full.
"""

from analytics_ingestion.kit.rest import TableSpec
from analytics_ingestion.kit.schema import Fields

KEY = ("id",)
SYNCED_AT = "_synced_at"
REQUIRED = (SYNCED_AT,)
SYNCED: Fields = {
    SYNCED_AT: (
        "timestamp",
        "When the last read that returned this row from Gorgias began.",
    )
}
ID: Fields = {"id": ("bigint", "Gorgias id; merge key.")}
CREATED: Fields = {
    "created_datetime": ("timestamp", "When Gorgias created the record.")
}
UPDATED: Fields = {"updated_datetime": ("timestamp", "When Gorgias last updated it.")}

TICKETS = TableSpec(
    name="tickets",
    path="tickets",
    key=KEY,
    description=(
        "Support tickets, trashed ones included, by update time, merged on id. "
        "A ticket merged into another, which Gorgias deletes, stays; events "
        "records the delete."
    ),
    window="updated_datetime",
    required=REQUIRED,
    fields={
        **ID,
        "external_id": ("text", "Id the ticket has in another system."),
        "status": ("text", "open or closed."),
        "priority": ("text", "Ticket priority, such as normal or high."),
        "channel": ("text", "Channel the ticket came in on, such as email."),
        "via": ("text", "How the ticket was created, such as email or api."),
        "from_agent": ("bool", "Whether an agent opened the ticket."),
        "spam": ("bool", "Whether the ticket is marked as spam."),
        "language": ("text", "Language Gorgias detected, ISO 639-1."),
        "subject": ("text", "The ticket's subject."),
        "customer__id": ("bigint", "Customer the ticket is with."),
        "customer__email": ("text", "The customer's email address."),
        "assignee_user__id": ("bigint", "Agent assigned the ticket."),
        "assignee_team__id": ("bigint", "Team assigned the ticket."),
        "tags": ("json", "Tags on the ticket: id, name and decoration."),
        "custom_fields": ("json", "Ticket field values, by field id."),
        "meta": ("json", "Key-value data integrations set on the ticket."),
        "integrations": ("json", "Integrations linked to the ticket."),
        "messages_count": ("bigint", "Messages on the ticket."),
        "is_unread": ("bool", "Whether the ticket has unread messages."),
        **CREATED,
        "opened_datetime": ("timestamp", "When an agent first opened it."),
        "last_received_message_datetime": (
            "timestamp",
            "When the customer last wrote.",
        ),
        "last_message_datetime": ("timestamp", "When the last message came."),
        **UPDATED,
        "closed_datetime": ("timestamp", "When it was last closed."),
        "trashed_datetime": ("timestamp", "When it was trashed; null if not."),
        "snooze_datetime": ("timestamp", "When a snoozed ticket reopens."),
        **SYNCED,
    },
)
MESSAGES = TableSpec(
    name="messages",
    path="messages",
    key=KEY,
    description=(
        "Messages on tickets, by creation time, merged on id. A message Gorgias "
        "deletes stays; events records the delete."
    ),
    window="created_datetime",
    required=REQUIRED,
    fields={
        **ID,
        "ticket_id": ("bigint", "Ticket the message is on."),
        "external_id": ("text", "Id the message has in another system."),
        "channel": ("text", "Channel of the message, such as email or chat."),
        "via": ("text", "How the message was sent, such as helpdesk or api."),
        "from_agent": ("bool", "Whether an agent or rule wrote it."),
        "public": ("bool", "False for an internal note."),
        "sender__id": ("bigint", "User or customer who sent it."),
        "sender__email": ("text", "The sender's email address."),
        "receiver__id": ("bigint", "User or customer it was sent to."),
        "receiver__email": ("text", "The receiver's email address."),
        "source": ("json", "Addresses it came from and went to, by channel."),
        "integration_id": ("bigint", "Integration it was sent through."),
        "rule_id": ("bigint", "Rule that sent it; null if none."),
        "subject": ("text", "The message's subject."),
        "body_text": ("text", "The message as plain text."),
        "stripped_text": ("text", "Plain text without quoted replies."),
        "attachments": ("json", "Attached files: name, size, type and url."),
        "macros": ("json", "Macros the agent applied."),
        "intents": ("json", "Intents Gorgias detected."),
        **CREATED,
        "sent_datetime": ("timestamp", "When it was sent."),
        "failed_datetime": ("timestamp", "When sending failed; null if not."),
        "opened_datetime": ("timestamp", "When the receiver opened it."),
        "deleted_datetime": ("timestamp", "When it was deleted; null if not."),
        **SYNCED,
    },
)
CUSTOMERS = TableSpec(
    name="customers",
    path="customers",
    key=KEY,
    description=(
        "Customers, by update time, merged on id. A customer Gorgias deletes "
        "stays; events records the delete."
    ),
    window="updated_datetime",
    required=REQUIRED,
    fields={
        **ID,
        "external_id": ("text", "Id the customer has in another system."),
        "email": ("text", "Primary email address."),
        "name": ("text", "Full name."),
        "firstname": ("text", "First name."),
        "lastname": ("text", "Last name."),
        "language": ("text", "Preferred language, ISO 639-1."),
        "timezone": ("text", "IANA time zone."),
        "note": ("text", "Notes agents wrote about the customer."),
        "channels": ("json", "Email addresses, phones and other channels."),
        **CREATED,
        **UPDATED,
        **SYNCED,
    },
)
EVENTS = TableSpec(
    name="events",
    path="events",
    key=KEY,
    description=(
        "Gorgias's change log, such as ticket-created, ticket-assigned or "
        "ticket-deleted, by creation time, merged on id."
    ),
    window="created_datetime",
    required=REQUIRED,
    fields={
        **ID,
        "type": ("text", "What happened, such as ticket-deleted."),
        "object_type": ("text", "Kind of record, such as Ticket."),
        "object_id": ("bigint", "Id of the record it happened to."),
        "user_id": ("bigint", "User who did it; null for a rule or Gorgias."),
        "data__score": (
            "bigint",
            "satisfaction-survey-responded: the score given, 1 to 5.",
        ),
        "data__body_text": (
            "text",
            "satisfaction-survey-responded: the customer's comment.",
        ),
        "data__source_ticket__id": (
            "bigint",
            "ticket-merged: the ticket merged away into object_id.",
        ),
        "data__source_customer_id": (
            "bigint",
            "customer-merged: the customer merged away into object_id.",
        ),
        "context": ("text", "Id shared by events of one action."),
        **CREATED,
        **SYNCED,
    },
)
# The lists Gorgias filters by time itself. Each other windowed list is read
# newest first and stops at the window's start.
FILTERED = (EVENTS.name,)
SATISFACTION_SURVEYS = TableSpec(
    name="satisfaction_surveys",
    path="satisfaction-surveys",
    key=KEY,
    description=(
        "Satisfaction (CSAT) surveys, by creation time, merged on id. A survey "
        "is sent and answered up to about three weeks after it is created; "
        "events records each send and answer."
    ),
    window="created_datetime",
    required=REQUIRED,
    fields={
        **ID,
        "ticket_id": ("bigint", "Ticket the survey is about."),
        "customer_id": ("bigint", "Customer it was sent to."),
        "score": ("bigint", "Score from 1 to 5; null until answered."),
        "body_text": ("text", "The customer's comment."),
        **CREATED,
        "should_send_datetime": ("timestamp", "When it is due to be sent."),
        "sent_datetime": ("timestamp", "When it was sent."),
        "scored_datetime": ("timestamp", "When the customer answered."),
        **SYNCED,
    },
)
USERS = TableSpec(
    name="users",
    path="users",
    key=KEY,
    description="Every Gorgias user (agent, admin or bot), replaced by each read.",
    required=REQUIRED,
    fields={
        **ID,
        "external_id": ("text", "Id the user has in another system."),
        "email": ("text", "Email address."),
        "name": ("text", "Full name."),
        "firstname": ("text", "First name."),
        "lastname": ("text", "Last name."),
        "role__name": ("text", "Role, such as admin, agent or bot."),
        "active": ("bool", "Whether the user can sign in."),
        "timezone": ("text", "IANA time zone."),
        "language": ("text", "Interface language."),
        **CREATED,
        **UPDATED,
        "deactivated_datetime": ("timestamp", "When it was deactivated."),
        **SYNCED,
    },
)
TEAMS = TableSpec(
    name="teams",
    path="teams",
    key=KEY,
    description="Every team of users, replaced in full by each read.",
    required=REQUIRED,
    fields={
        **ID,
        "name": ("text", "Team name."),
        "description": ("text", "Longer description."),
        "members": ("json", "Users in the team: id, name and email."),
        **CREATED,
        **SYNCED,
    },
)
TAGS = TableSpec(
    name="tags",
    path="tags",
    key=KEY,
    description="Every ticket tag, replaced in full by each read.",
    required=REQUIRED,
    fields={
        **ID,
        "name": ("text", "Tag name."),
        "description": ("text", "Longer description."),
        "usage": ("bigint", "Tickets the tag is on."),
        **CREATED,
        "deleted_datetime": ("timestamp", "When it was deleted; null if not."),
        **SYNCED,
    },
)
SPECS = (
    TICKETS,
    MESSAGES,
    CUSTOMERS,
    EVENTS,
    SATISFACTION_SURVEYS,
    USERS,
    TEAMS,
    TAGS,
)
