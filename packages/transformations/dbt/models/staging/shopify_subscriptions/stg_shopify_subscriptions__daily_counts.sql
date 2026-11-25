with source as (
    select * from {{ source('shopify_subscriptions', 'subscriptions') }}
)

select
    shop_id,
    day,
    cast(active_subscriptions as bigint) as active_subscriptions,
    cast(subscriptions_added as bigint) as subscriptions_added,
    cast(subscriptions_canceled as bigint) as subscriptions_canceled,
    _run_id as source_run_id,
    {{ utc_timestamp('_observed_at') }} as source_observed_at,
    _api_version as source_api_version,
    cast(_extraction_revision as bigint) as source_extraction_revision
from source
