with source as (
    select * from {{ source('gorgias', 'messages') }}
),

deleted as (
    select distinct object_id
    from {{ source('gorgias', 'events') }}
    where type = 'ticket-message-deleted'
),

-- A merge moves a ticket's messages to the ticket it merges into.
merged as (
    select
        merged_id,
        survivor_id
    from {{ ref('stg_gorgias__merges') }}
    where object_type = 'Ticket'
)

select
    source.id as message_id,
    coalesce(merged.survivor_id, source.ticket_id) as ticket_id,
    source.ticket_id as original_ticket_id,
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
left join merged on source.ticket_id = merged.merged_id
left join deleted on source.id = deleted.object_id
where
    source.deleted_datetime is null
    and deleted.object_id is null
