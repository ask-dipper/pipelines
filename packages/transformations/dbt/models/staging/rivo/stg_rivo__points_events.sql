-- One row per Rivo points event: the earn and spend ledger, revocations
-- included as events of their own. Events of a customer Rivo no longer lists
-- are left out; raw keeps them.
with source as (
    select * from {{ source('rivo', 'points_events') }}
),

customers as (
    select id from {{ source('rivo', 'customers') }}
)

select
    source.id as points_event_id,
    source.customer__id as customer_id,
    source.points_amount as points,
    source.points_diff as points_change,
    cast(source.credits_amount as decimal(38, 9)) as credits_amount,
    source.source as event_source,
    source.title,
    source.internal_note,
    source.external_note,
    source.custom_action_name,
    source.order_id as shopify_order_id,
    source.points_purchases_id as points_redemption_id,
    source.earning_rule_id,
    source.sourceable_id,
    coalesce(source.hidden, false) as is_hidden,
    source.revoked_at is not null as is_revoked,
    {{ utc_timestamp('source.applied_at') }} as applied_at,
    {{ utc_timestamp('source.approved_at') }} as approved_at,
    {{ utc_timestamp('source.revoked_at') }} as revoked_at,
    {{ utc_timestamp('source.per_event_expiration_at') }} as expires_at
from source
where
    source.customer__id is null
    or exists (
        select 1 from customers
        where customers.id = source.customer__id
    )
