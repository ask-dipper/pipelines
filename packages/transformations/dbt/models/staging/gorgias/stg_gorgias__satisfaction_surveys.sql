with source as (
    select * from {{ source('gorgias', 'satisfaction_surveys') }}
),

-- A survey is sent and answered after its row was read; its events say when.
sent as (
    select
        object_id,
        max(created_datetime) as sent_datetime
    from {{ source('gorgias', 'events') }}
    where type = 'satisfaction-survey-sent'
    group by object_id
),

answered as (
    select
        object_id,
        data__score as score,
        data__body_text as body_text,
        created_datetime as scored_datetime
    from {{ source('gorgias', 'events') }}
    where type = 'satisfaction-survey-responded'
    qualify
        row_number() over (
            partition by object_id order by created_datetime desc, id desc
        ) = 1
),

merged as (
    select
        object_type,
        merged_id,
        survivor_id
    from {{ ref('stg_gorgias__merges') }}
)

select
    source.id as survey_id,
    coalesce(merged_ticket.survivor_id, source.ticket_id) as ticket_id,
    coalesce(merged_customer.survivor_id, source.customer_id) as customer_id,
    coalesce(answered.score, source.score) as score,
    coalesce(answered.body_text, source.body_text) as comment_text,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.should_send_datetime') }} as send_due_at,
    {{ utc_timestamp('coalesce(sent.sent_datetime, source.sent_datetime)') }}
        as sent_at,
    {{ utc_timestamp(
        'coalesce(answered.scored_datetime, source.scored_datetime)'
    ) }} as scored_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
left join sent on source.id = sent.object_id
left join answered on source.id = answered.object_id
left join merged as merged_ticket
    on
        merged_ticket.object_type = 'Ticket'
        and source.ticket_id = merged_ticket.merged_id
left join merged as merged_customer
    on
        merged_customer.object_type = 'Customer'
        and source.customer_id = merged_customer.merged_id
