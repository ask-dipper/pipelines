with source as (
    select * from {{ source('shopify_customers', 'customers') }}
),

-- Shopify's summaries change without updated_at, so each load lists them for
-- every customer.
summaries as (
    select * from {{ source('shopify_customers', 'customer_summaries') }}
)

select
    source.shop_id,
    source.customer_id,
    source.legacy_id,
    source.first_name,
    source.last_name,
    source.display_name,
    source.locale,
    source.account_state,
    source.product_subscriber_status,
    source.customer_note,
    source.default_address_id,
    source.email_address,
    source.email_marketing_state,
    source.email_marketing_opt_in_level,
    source.email_marketing_source_location_id,
    source.email_open_tracking_level,
    source.phone_number,
    summaries.shopify_lifetime_spent_currency_code,
    summaries.shopify_last_order_id,
    summaries.shopify_predicted_spend_tier,
    summaries.shopify_rfm_group,
    source.tax_id,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    {{ utc_timestamp(
        'source.email_marketing_updated_at'
    ) }} as email_marketing_updated_at,
    source.is_email_verified,
    source.is_data_sale_opted_out,
    source.is_tax_exempt,
    source.is_email_format_valid,
    cast(summaries.shopify_order_count as bigint) as shopify_order_count,
    summaries.shopify_lifetime_spent_amount,
    source.sms_marketing_state,
    source.sms_marketing_opt_in_level,
    source.sms_marketing_collected_from,
    {{ utc_timestamp(
        'source.sms_marketing_updated_at'
    ) }} as sms_marketing_updated_at,
    source.sms_marketing_source_location_id,
    source.whatsapp_marketing_state,
    source.whatsapp_marketing_opt_in_level,
    source.whatsapp_marketing_collected_from,
    {{ utc_timestamp(
        'source.whatsapp_marketing_updated_at'
    ) }} as whatsapp_marketing_updated_at,
    source.whatsapp_marketing_source_location_id
from source
left join summaries
    on
        source.shop_id = summaries.shop_id
        and source.customer_id = summaries.customer_id
