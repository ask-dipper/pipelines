with source as (
    select * from {{ source('shopify_customers', 'customers') }}
)

select
    shop_id,
    customer_id,
    legacy_id,
    first_name,
    last_name,
    display_name,
    locale,
    account_state,
    product_subscriber_status,
    customer_note,
    default_address_id,
    email_address,
    email_marketing_state,
    email_marketing_opt_in_level,
    email_marketing_source_location_id,
    email_open_tracking_level,
    phone_number,
    tax_id,
    {{ utc_timestamp('created_at') }} as created_at,
    {{ utc_timestamp('updated_at') }} as updated_at,
    {{ utc_timestamp(
        'email_marketing_updated_at'
    ) }} as email_marketing_updated_at,
    is_email_verified,
    is_data_sale_opted_out,
    is_tax_exempt,
    is_email_format_valid,
    sms_marketing_state,
    sms_marketing_opt_in_level,
    sms_marketing_collected_from,
    {{ utc_timestamp('sms_marketing_updated_at') }} as sms_marketing_updated_at,
    sms_marketing_source_location_id,
    whatsapp_marketing_state,
    whatsapp_marketing_opt_in_level,
    whatsapp_marketing_collected_from,
    {{ utc_timestamp(
        'whatsapp_marketing_updated_at'
    ) }} as whatsapp_marketing_updated_at,
    whatsapp_marketing_source_location_id
from source
