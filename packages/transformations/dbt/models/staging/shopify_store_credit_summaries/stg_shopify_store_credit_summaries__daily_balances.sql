with source as (
    select * from {{ source(
        'shopify_store_credit_summaries', 'store_credit_summaries'
    ) }}
)

select
    shop_id,
    day,
    currency_code,
    starting_store_credit_balance as starting_balance_amount,
    ending_store_credit_balance as ending_balance_amount,
    store_credit_balance_net_change as net_change_amount,
    _run_id as source_run_id,
    {{ utc_timestamp('_observed_at') }} as source_observed_at,
    _api_version as source_api_version,
    cast(_extraction_revision as bigint) as source_extraction_revision
from source
