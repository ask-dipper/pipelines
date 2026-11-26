"""The raw Gorgias tables: their endpoints, columns and row shape.

Each table keeps only the columns declared here, so a field Gorgias adds is
ignored until it is declared. A column reads one field of the record, or a
field of an object in it: ``customer__id`` is ``customer.id``. Values keep
Gorgias's JSON types; times are UTC. A list or an object Gorgias shapes by
channel or integration stays one JSON column, and staging reads what it
needs.

Message bodies are kept as text only: the HTML copies, headers and
signatures are not loaded. An event keeps only the details staging uses,
not its whole ``data``: a ticket-merged event's carries the merged ticket
and its customer in full.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TSchemaContract, TTableSchemaColumns

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import column

KEY = "id"
SYNCED_AT = "_synced_at"
CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "freeze",
    "data_type": "freeze",
}
_SYNCED_AT_DESCRIPTION = "When the last read that returned this row from Gorgias began."


@dataclass(frozen=True)
class Field:
    """One column: the record's field at ``path``, of ``data_type``."""

    path: tuple[str, ...]
    data_type: TDataType
    description: str

    @property
    def name(self) -> str:
        return "__".join(self.path)


def field(path: str, data_type: TDataType, description: str) -> Field:
    """A field by its dotted path, such as ``customer.id``."""
    return Field(tuple(path.split(".")), data_type, description)


@dataclass(frozen=True)
class Table:
    """One Gorgias list endpoint and the table it loads."""

    name: str
    path: str
    description: str
    fields: tuple[Field, ...]
    # The time a window reads by; None reads every row, as a snapshot.
    window: str | None = None
    # Whether Gorgias filters the list by ``window`` itself. Otherwise the
    # list is read newest first and stops at the window's start.
    filtered: bool = False

    @property
    def manifest(self) -> windowed.Table:
        """The table as the source's manifest lists it."""
        return windowed.Table(self.name, (KEY,), self.window, self.description)

    def columns(self) -> TTableSchemaColumns:
        declared: TTableSchemaColumns = {
            item.name: column(
                item.name,
                item.data_type,
                nullable=item.name != KEY,
                description=item.description,
            )
            for item in self.fields
        }
        declared[SYNCED_AT] = column(
            SYNCED_AT, "timestamp", nullable=False, description=_SYNCED_AT_DESCRIPTION
        )
        return declared

    def row(self, item: object, synced_at: datetime) -> dict[str, object]:
        """The declared columns of one Gorgias record, read at ``synced_at``."""
        record = json_object(item)
        if record is None or record.get(KEY) is None:
            raise ValueError(f"Gorgias {self.path} returned a record without an id")
        row = {item.name: _dig(record, item.path) for item in self.fields}
        row[SYNCED_AT] = synced_at
        return row


def _dig(record: Mapping[str, object], path: tuple[str, ...]) -> object:
    value: object = record
    for key in path:
        found = json_object(value)
        if found is None:
            return None
        value = found.get(key)
    return value


ID = field("id", "bigint", "Gorgias id; merge key.")
CREATED = field("created_datetime", "timestamp", "When Gorgias created the record.")
UPDATED = field("updated_datetime", "timestamp", "When Gorgias last updated it.")

TICKETS = Table(
    name="tickets",
    path="tickets",
    description=(
        "Support tickets, trashed ones included, by update time, merged on id. "
        "A ticket merged into another, which Gorgias deletes, stays; events "
        "records the delete."
    ),
    window="updated_datetime",
    fields=(
        ID,
        field("external_id", "text", "Id the ticket has in another system."),
        field("status", "text", "open or closed."),
        field("priority", "text", "Ticket priority, such as normal or high."),
        field("channel", "text", "Channel the ticket came in on, such as email."),
        field("via", "text", "How the ticket was created, such as email or api."),
        field("from_agent", "bool", "Whether an agent opened the ticket."),
        field("spam", "bool", "Whether the ticket is marked as spam."),
        field("language", "text", "Language Gorgias detected, ISO 639-1."),
        field("subject", "text", "The ticket's subject."),
        field("customer.id", "bigint", "Customer the ticket is with."),
        field("customer.email", "text", "The customer's email address."),
        field("assignee_user.id", "bigint", "Agent assigned the ticket."),
        field("assignee_team.id", "bigint", "Team assigned the ticket."),
        field("tags", "json", "Tags on the ticket: id, name and decoration."),
        field("custom_fields", "json", "Ticket field values, by field id."),
        field("meta", "json", "Key-value data integrations set on the ticket."),
        field("integrations", "json", "Integrations linked to the ticket."),
        field("messages_count", "bigint", "Messages on the ticket."),
        field("is_unread", "bool", "Whether the ticket has unread messages."),
        CREATED,
        field("opened_datetime", "timestamp", "When an agent first opened it."),
        field(
            "last_received_message_datetime",
            "timestamp",
            "When the customer last wrote.",
        ),
        field("last_message_datetime", "timestamp", "When the last message came."),
        UPDATED,
        field("closed_datetime", "timestamp", "When it was last closed."),
        field("trashed_datetime", "timestamp", "When it was trashed; null if not."),
        field("snooze_datetime", "timestamp", "When a snoozed ticket reopens."),
    ),
)
MESSAGES = Table(
    name="messages",
    path="messages",
    description=(
        "Messages on tickets, by creation time, merged on id. A message Gorgias "
        "deletes stays; events records the delete."
    ),
    window="created_datetime",
    fields=(
        ID,
        field("ticket_id", "bigint", "Ticket the message is on."),
        field("external_id", "text", "Id the message has in another system."),
        field("channel", "text", "Channel of the message, such as email or chat."),
        field("via", "text", "How the message was sent, such as helpdesk or api."),
        field("from_agent", "bool", "Whether an agent or rule wrote it."),
        field("public", "bool", "False for an internal note."),
        field("sender.id", "bigint", "User or customer who sent it."),
        field("sender.email", "text", "The sender's email address."),
        field("receiver.id", "bigint", "User or customer it was sent to."),
        field("receiver.email", "text", "The receiver's email address."),
        field("source", "json", "Addresses it came from and went to, by channel."),
        field("integration_id", "bigint", "Integration it was sent through."),
        field("rule_id", "bigint", "Rule that sent it; null if none."),
        field("subject", "text", "The message's subject."),
        field("body_text", "text", "The message as plain text."),
        field("stripped_text", "text", "Plain text without quoted replies."),
        field("attachments", "json", "Attached files: name, size, type and url."),
        field("macros", "json", "Macros the agent applied."),
        field("intents", "json", "Intents Gorgias detected."),
        CREATED,
        field("sent_datetime", "timestamp", "When it was sent."),
        field("failed_datetime", "timestamp", "When sending failed; null if not."),
        field("opened_datetime", "timestamp", "When the receiver opened it."),
        field("deleted_datetime", "timestamp", "When it was deleted; null if not."),
    ),
)
CUSTOMERS = Table(
    name="customers",
    path="customers",
    description=(
        "Customers, by update time, merged on id. A customer Gorgias deletes "
        "stays; events records the delete."
    ),
    window="updated_datetime",
    fields=(
        ID,
        field("external_id", "text", "Id the customer has in another system."),
        field("email", "text", "Primary email address."),
        field("name", "text", "Full name."),
        field("firstname", "text", "First name."),
        field("lastname", "text", "Last name."),
        field("language", "text", "Preferred language, ISO 639-1."),
        field("timezone", "text", "IANA time zone."),
        field("note", "text", "Notes agents wrote about the customer."),
        field("channels", "json", "Email addresses, phones and other channels."),
        CREATED,
        UPDATED,
    ),
)
EVENTS = Table(
    name="events",
    path="events",
    description=(
        "Gorgias's change log, such as ticket-created, ticket-assigned or "
        "ticket-deleted, by creation time, merged on id."
    ),
    window="created_datetime",
    filtered=True,
    fields=(
        ID,
        field("type", "text", "What happened, such as ticket-deleted."),
        field("object_type", "text", "Kind of record, such as Ticket."),
        field("object_id", "bigint", "Id of the record it happened to."),
        field("user_id", "bigint", "User who did it; null for a rule or Gorgias."),
        field(
            "data.score",
            "bigint",
            "satisfaction-survey-responded: the score given, 1 to 5.",
        ),
        field(
            "data.body_text",
            "text",
            "satisfaction-survey-responded: the customer's comment.",
        ),
        field(
            "data.source_ticket.id",
            "bigint",
            "ticket-merged: the ticket merged away into object_id.",
        ),
        field(
            "data.source_customer_id",
            "bigint",
            "customer-merged: the customer merged away into object_id.",
        ),
        field("context", "text", "Id shared by events of one action."),
        CREATED,
    ),
)
SATISFACTION_SURVEYS = Table(
    name="satisfaction_surveys",
    path="satisfaction-surveys",
    description=(
        "Satisfaction (CSAT) surveys, by creation time, merged on id. A survey "
        "is sent and answered up to about three weeks after it is created; "
        "events records each send and answer."
    ),
    window="created_datetime",
    fields=(
        ID,
        field("ticket_id", "bigint", "Ticket the survey is about."),
        field("customer_id", "bigint", "Customer it was sent to."),
        field("score", "bigint", "Score from 1 to 5; null until answered."),
        field("body_text", "text", "The customer's comment."),
        CREATED,
        field("should_send_datetime", "timestamp", "When it is due to be sent."),
        field("sent_datetime", "timestamp", "When it was sent."),
        field("scored_datetime", "timestamp", "When the customer answered."),
    ),
)
USERS = Table(
    name="users",
    path="users",
    description="Every Gorgias user (agent, admin or bot), replaced by each read.",
    fields=(
        ID,
        field("external_id", "text", "Id the user has in another system."),
        field("email", "text", "Email address."),
        field("name", "text", "Full name."),
        field("firstname", "text", "First name."),
        field("lastname", "text", "Last name."),
        field("role.name", "text", "Role, such as admin, agent or bot."),
        field("active", "bool", "Whether the user can sign in."),
        field("timezone", "text", "IANA time zone."),
        field("language", "text", "Interface language."),
        CREATED,
        UPDATED,
        field("deactivated_datetime", "timestamp", "When it was deactivated."),
    ),
)
TEAMS = Table(
    name="teams",
    path="teams",
    description="Every team of users, replaced in full by each read.",
    fields=(
        ID,
        field("name", "text", "Team name."),
        field("description", "text", "Longer description."),
        field("members", "json", "Users in the team: id, name and email."),
        CREATED,
    ),
)
TAGS = Table(
    name="tags",
    path="tags",
    description="Every ticket tag, replaced in full by each read.",
    fields=(
        ID,
        field("name", "text", "Tag name."),
        field("description", "text", "Longer description."),
        field("usage", "bigint", "Tickets the tag is on."),
        CREATED,
        field("deleted_datetime", "timestamp", "When it was deleted; null if not."),
    ),
)
TABLES: Mapping[str, Table] = {
    table.name: table
    for table in (
        TICKETS,
        MESSAGES,
        CUSTOMERS,
        EVENTS,
        SATISFACTION_SURVEYS,
        USERS,
        TEAMS,
        TAGS,
    )
}
