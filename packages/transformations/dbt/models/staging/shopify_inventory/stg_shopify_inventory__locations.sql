with records as (
    select * from {{ source('shopify_inventory', 'locations') }}
)

select
    records.shop_id,
    records.location_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.legacy_id,
    records.name,
    records.is_active,
    records.address_verified,
    {{ utc_timestamp('records.created_at') }} as created_at,
    records.deactivated_at,
    records.fulfills_online_orders,
    records.is_fulfillment_service,
    records.ships_inventory,
    records.fulfillment_service_id,
    records.fulfillment_service_handle,
    records.fulfillment_service_name,
    records.address1,
    records.address2,
    records.city,
    records.province,
    records.province_code,
    records.country,
    records.country_code,
    records.zip,
    records.phone,
    records.latitude,
    records.longitude,
    records.local_pickup_instructions,
    records.local_pickup_time
from records
