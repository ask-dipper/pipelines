with rows_read as (
    select * from {{ source('shopify_products', 'publications') }}
)

select
    rows_read.shop_id,
    rows_read.publication_id,
    rows_read.name,
    rows_read.is_auto_publish,
    rows_read.supports_future_publishing,
    rows_read.catalog_id,
    rows_read.catalog_type,
    rows_read.catalog_title,
    rows_read.catalog_status
from rows_read
