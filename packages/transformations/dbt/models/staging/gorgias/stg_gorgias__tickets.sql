with source as (
    select * from {{ source('gorgias', 'tickets') }}
),

deleted as (
    select distinct object_id
    from {{ source('gorgias', 'events') }}
    where type = 'ticket-deleted'
),

-- A customer merged into another is that one now.
merged as (
    select
        merged_id,
        survivor_id
    from {{ ref('stg_gorgias__merges') }}
    where object_type = 'Customer'
)

select
    source.id as ticket_id,
    source.external_id,
    source.status,
    source.priority,
    source.channel,
    source.via,
    source.from_agent as is_from_agent,
    source.spam as is_spam,
    source.language,
    source.subject,
    coalesce(merged.survivor_id, source.customer__id) as customer_id,
    source.customer__email as customer_email,
    source.assignee_user__id as assignee_user_id,
    source.assignee_team__id as assignee_team_id,
    source.tags,
    source.custom_fields,
    source.meta,
    source.integrations,
    source.messages_count as message_count,
    source.is_unread,
    source.trashed_datetime is not null as is_trashed,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.opened_datetime') }} as opened_at,
    {{ utc_timestamp('source.last_received_message_datetime') }}
        as last_received_message_at,
    {{ utc_timestamp('source.last_message_datetime') }} as last_message_at,
    {{ utc_timestamp('source.updated_datetime') }} as updated_at,
    {{ utc_timestamp('source.closed_datetime') }} as closed_at,
    {{ utc_timestamp('source.trashed_datetime') }} as trashed_at,
    {{ utc_timestamp('source.snooze_datetime') }} as snoozed_until,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
left join merged on source.customer__id = merged.merged_id
-- Gorgias deletes a ticket merged into another; its ticket-deleted events
-- name them.
left join deleted on source.id = deleted.object_id
where deleted.object_id is null
