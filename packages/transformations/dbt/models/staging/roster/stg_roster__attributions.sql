with source as (
    select * from {{ source('roster', 'attributions') }}
),

deleted as (
    select
        row_key,
        confirmed_at
    from {{ source('roster', 'deletions') }}
    where table_name = 'attributions'
)

select
    source.attribution_id,
    source.attribution_method,
    source.attribution_source,
    source.attribution_status,
    source.attribution_type,
    cast(source.ambassador__contact_id as bigint) as ambassador_contact_id,
    source.ambassador__email_address as ambassador_email,
    source.ambassador__first_name as ambassador_first_name,
    source.ambassador__last_name as ambassador_last_name,
    cast(source.order__order_id as bigint) as roster_order_id,
    source.order__external_order_id as external_order_id,
    source.order__external_order_number as external_order_number,
    source.order__external_order_source as external_order_source,
    cast(source.order__order_date as timestamp) as ordered_at,
    cast(source.order__subtotal_price as decimal(38, 9))
        as order_subtotal_amount,
    cast(source.order__total_price as decimal(38, 9)) as order_total_amount,
    source.order__currency as order_currency,
    source.order__financial_status as financial_status,
    source.order__fulfillment_status as fulfillment_status,
    source.order__status as order_status,
    cast(source.order__cancelled_at as timestamp) as cancelled_at,
    source.order__discount_codes as discount_codes,
    source.order__referral_link_id as referral_link_id,
    cast(source.new_customer as boolean) as is_new_customer,
    cast(source.created_at as timestamp) as created_at,
    cast(source.updated_at as timestamp) as updated_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
left join deleted on source.attribution_id = deleted.row_key
-- A row read again after its deletion was confirmed is live again.
where
    deleted.row_key is null
    or source._synced_at >= deleted.confirmed_at
