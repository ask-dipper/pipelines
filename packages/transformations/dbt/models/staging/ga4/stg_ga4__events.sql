with source as (
    select * from {{ source('ga4', 'events') }}
)

select
    source.event_name,
    cast(source.date as date) as report_date,
    cast(source.event_count as bigint) as event_count,
    cast(source.total_users as bigint) as total_users,
    cast(source.event_value as decimal(38, 9)) as event_value
from source
