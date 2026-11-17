with source as (
    select * from {{ source('shopify_costs', 'costs') }}
)

select
    shop_id,
    day,
    sale_id,
    cost as cost_amount,
    currency_code,
    _run_id as source_run_id,
    {{ utc_timestamp('_observed_at') }} as source_observed_at,
    _api_version as source_api_version,
    cast(_extraction_revision as bigint) as source_extraction_revision
from source
