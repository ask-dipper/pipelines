with source as (
    select * from {{ source('klaviyo', 'event_attributions') }}
)

select
    source.event_id,
    source.id as attribution_id,
    source.attributed_event_id,
    source.campaign_id,
    source.campaign_message_id,
    source.flow_id,
    source.flow_message_id,
    source.flow_message_variation_id
from source
