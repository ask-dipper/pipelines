with children as (
    select * from {{ source('shopify_products', 'products__media') }}
)

select
    children.shop_id,
    children.product_id,
    children.media_id,
    cast(children.position as bigint) as media_position,
    children.media_content_type,
    children.status as media_status,
    children.alt_text,
    children.source_url,
    children.preview_image_url,
    cast(children.width as bigint) as width,
    cast(children.height as bigint) as height
from children
