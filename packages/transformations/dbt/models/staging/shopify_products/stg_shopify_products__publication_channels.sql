with rows_read as (
    select * from {{ source('shopify_products', 'publications__channels') }}
)

select
    rows_read.shop_id,
    rows_read.publication_id,
    rows_read.channel_id,
    rows_read.name,
    rows_read.handle,
    rows_read.app_id,
    rows_read.app_title
from rows_read
