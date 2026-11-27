-- One row per Rivo VIP tier membership, current and ended.
with source as (
    select * from {{ source('rivo', 'vip_tier_memberships') }}
)

select
    source.id as vip_tier_membership_id,
    source.customer_id as rivo_customer_id,
    source.vip_tier_id,
    source.source as membership_source,
    source.external_note,
    source.ended_at is null and source.revoked_at is null as is_current,
    {{ utc_timestamp('source.started_at') }} as started_at,
    {{ utc_timestamp('source.ended_at') }} as ended_at,
    {{ utc_timestamp('source.revoked_at') }} as revoked_at
from source
