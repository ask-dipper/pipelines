-- One row per view, click or dismissal of a Rivo referral widget.
with source as (
    select * from {{ source('rivo', 'widget_events') }}
)

select
    source.id as widget_event_id,
    source.customer_id as rivo_customer_id,
    source.app_widget_type as widget_type,
    source.action_type,
    source.source as event_source,
    source.url_path,
    source.visitor_token,
    source.properties,
    {{ utc_timestamp('source.time_at') }} as occurred_at
from source
