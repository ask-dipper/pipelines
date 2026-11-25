with source as (
    select * from {{ source('klaviyo', 'profiles') }}
)

select
    source.id as profile_id,
    source.email,
    source.phone_number,
    source.external_id,
    source.first_name,
    source.last_name,
    source.locale,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    {{ utc_timestamp('source.last_event_date') }} as last_event_at,
    source.location,
    source.properties,
    source.subscriptions
from source
