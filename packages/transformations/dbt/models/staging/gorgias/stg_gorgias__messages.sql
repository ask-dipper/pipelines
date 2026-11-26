with source as (
    select * from {{ source('gorgias', 'messages') }}
),

deleted as (
    select distinct
        object_id,
        type
    from {{ source('gorgias', 'events') }}
    where type in ('ticket-message-deleted', 'ticket-deleted')
)

select
    source.id as message_id,
    source.ticket_id,
    source.external_id,
    source.channel,
    source.via,
    source.from_agent as is_from_agent,
    source.public as is_public,
    source.sender__id as sender_id,
    source.sender__email as sender_email,
    source.receiver__id as receiver_id,
    source.receiver__email as receiver_email,
    source.source,
    source.integration_id,
    source.rule_id,
    source.subject,
    source.body_text,
    source.stripped_text,
    source.attachments,
    source.macros,
    source.intents,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.sent_datetime') }} as sent_at,
    {{ utc_timestamp('source.failed_datetime') }} as failed_at,
    {{ utc_timestamp('source.opened_datetime') }} as opened_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
-- A message is gone once it, or its ticket, is deleted.
left join deleted as deleted_message
    on
        source.id = deleted_message.object_id
        and deleted_message.type = 'ticket-message-deleted'
left join deleted as deleted_ticket
    on
        source.ticket_id = deleted_ticket.object_id
        and deleted_ticket.type = 'ticket-deleted'
where
    source.deleted_datetime is null
    and deleted_message.object_id is null
    and deleted_ticket.object_id is null
