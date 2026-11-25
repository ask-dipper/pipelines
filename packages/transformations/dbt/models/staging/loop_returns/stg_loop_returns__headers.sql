-- Enabled when client.yaml lists loop_returns. One row per return, at the
-- latest state a load read: each load merges the returns updated in its window.
-- No legacy table fallback is allowed. A missing feed is not a zero fee.
with headers as (
    select * from {{ source('loop_return_headers', 'returns') }}
)

select
    shop_id,
    return_id,
    'gid://shopify/Order/' || shopify_order_id as order_id,
    return_state,
    {{ utc_timestamp('created_at') }} as created_at,
    {{ utc_timestamp('updated_at') }} as updated_at,
    currency as currency_code,
    return_total as return_total_amount,
    refund as refund_amount,
    handling_fee as handling_fee_amount,
    gift_card as gift_card_amount,
    exchange_total as exchange_total_amount,
    upsell as upsell_amount
from headers
