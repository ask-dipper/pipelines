with source as (
    select * from {{ source('klaviyo', 'account') }}
)

select
    source.id as account_id,
    source.test_account as is_test_account,
    source.industry,
    source.timezone as time_zone,
    source.preferred_currency as preferred_currency_code,
    source.locale,
    source.public_api_key
from source
