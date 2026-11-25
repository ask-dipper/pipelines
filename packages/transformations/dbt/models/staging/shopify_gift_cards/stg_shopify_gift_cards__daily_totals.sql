with source as (
    select * from {{ source('shopify_gift_cards', 'gift_cards') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    currency_code,
    starting_gift_card_balance as starting_balance_amount,
    issued_gift_card_balance as issued_balance_amount,
    sold_gift_card_balance as sold_balance_amount,
    adjusted_gift_card_value as adjusted_amount,
    disabled_gift_card_value as disabled_amount,
    ending_gift_card_balance as ending_balance_amount,
    gift_card_balance_net_change as net_change_amount,
    cast(gift_cards_issued as bigint) as gift_cards_issued,
    cast(gift_cards_adjusted as bigint) as gift_cards_adjusted,
    cast(gift_cards_disabled as bigint) as gift_cards_disabled
from source
