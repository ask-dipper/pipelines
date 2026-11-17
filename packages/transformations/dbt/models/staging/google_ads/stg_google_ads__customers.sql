with source as (
    select * from {{ source('google_ads', 'customer') }}
)

select
    source.customer_id,
    source.descriptive_name as customer_name,
    source.currency_code,
    source.time_zone,
    source.status,
    cast(source.manager as boolean) as is_manager,
    cast(source.test_account as boolean) as is_test_account
from source
