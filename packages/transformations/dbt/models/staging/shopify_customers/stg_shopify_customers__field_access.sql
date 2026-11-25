with source as (
    select * from {{ source('shopify_customers', 'customer_field_access') }}
)

select
    shop_id,
    field_group,
    status
from source
