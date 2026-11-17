with source as (
    select * from {{ source('klaviyo', 'account') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'account'
)

select
    source.id as account_id,
    source.test_account as is_test_account,
    source.industry,
    source.timezone as time_zone,
    source.preferred_currency as preferred_currency_code,
    source.locale,
    source.public_api_key,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at,
    source._seen_at < sweeps.swept_at as is_deleted_at_source
from source
cross join sweeps
