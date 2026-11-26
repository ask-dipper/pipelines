with source as (
    select * from {{ source('gorgias', 'satisfaction_surveys') }}
)

select
    source.id as survey_id,
    source.ticket_id,
    source.customer_id,
    source.score,
    source.body_text as comment_text,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.should_send_datetime') }} as send_due_at,
    {{ utc_timestamp('source.sent_datetime') }} as sent_at,
    {{ utc_timestamp('source.scored_datetime') }} as scored_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
