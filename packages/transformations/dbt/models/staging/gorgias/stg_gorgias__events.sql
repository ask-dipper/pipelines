with source as (
    select * from {{ source('gorgias', 'events') }}
)

select
    source.id as event_id,
    source.type as event_type,
    source.object_type,
    source.object_id,
    source.user_id,
    source.data__score as survey_score,
    source.data__body_text as survey_comment_text,
    coalesce(source.data__source_ticket__id, source.data__source_customer_id)
        as merged_id,
    source.context,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
