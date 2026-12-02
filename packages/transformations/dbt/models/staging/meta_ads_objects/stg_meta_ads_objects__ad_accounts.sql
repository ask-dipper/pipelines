with source as (
    select * from {{ source('meta_ads_objects', 'ad_accounts') }}
)

select
    source.id as ad_account_id,
    source.account_id,
    source.name as ad_account_name,
    source.currency as currency_code,
    source.timezone_name as time_zone,
    source.timezone_offset_hours_utc as time_zone_offset_hours_utc,
    source.account_status as account_status_code,
    source.disable_reason as disable_reason_code,
    {{ utc_timestamp('source.created_time') }} as created_at
from source
