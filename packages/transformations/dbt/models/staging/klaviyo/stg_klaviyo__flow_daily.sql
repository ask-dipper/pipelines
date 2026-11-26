with source as (
    select * from {{ source('klaviyo', 'flow_daily') }}
)

select
    source.flow_id,
    source.flow_message_id,
    source.send_channel,
    source.flow_name,
    source.flow_message_name,
    source.day as report_date,
    cast(source.recipients as bigint) as recipients,
    cast(source.delivered as bigint) as delivered,
    cast(source.bounced as bigint) as bounced,
    cast(source.failed as bigint) as failed,
    cast(source.opens as bigint) as opens,
    cast(source.opens_unique as bigint) as opens_unique,
    cast(source.clicks as bigint) as clicks,
    cast(source.clicks_unique as bigint) as clicks_unique,
    cast(source.conversions as bigint) as conversions,
    cast(source.conversion_uniques as bigint) as conversion_uniques,
    cast(source.conversion_value as decimal(38, 9)) as conversion_value,
    cast(source.unsubscribes as bigint) as unsubscribes,
    cast(source.unsubscribe_uniques as bigint) as unsubscribe_uniques,
    cast(source.spam_complaints as bigint) as spam_complaints
from source
