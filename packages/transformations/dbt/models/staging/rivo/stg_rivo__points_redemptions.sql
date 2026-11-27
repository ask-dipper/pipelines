-- One row per reward a Rivo customer redeemed, as it is now.
with source as (
    select * from {{ source('rivo', 'points_redemptions') }}
)

select
    source.id as points_redemption_id,
    source.customer__id as customer_id,
    source.reward__id as reward_id,
    source.name as reward_name,
    source.code as discount_code,
    source.points_amount as points_spent,
    cast(source.credits_amount as decimal(38, 9)) as credits_amount,
    source.used_at is not null as is_used,
    source.refunded_at is not null as is_refunded,
    source.revoked_at is not null as is_revoked,
    {{ utc_timestamp('source.applied_at') }} as redeemed_at,
    {{ utc_timestamp('source.expires_at') }} as expires_at,
    {{ utc_timestamp('source.used_at') }} as used_at,
    {{ utc_timestamp('source.refunded_at') }} as refunded_at,
    {{ utc_timestamp('source.revoked_at') }} as revoked_at
from source
