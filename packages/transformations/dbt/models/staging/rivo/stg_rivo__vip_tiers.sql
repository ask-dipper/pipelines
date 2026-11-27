-- One row per Rivo VIP tier the program has now.
with source as (
    select * from {{ source('rivo', 'vip_tiers') }}
)

select
    source.id as vip_tier_id,
    source.name as vip_tier_name,
    source.threshold,
    source.perks,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
