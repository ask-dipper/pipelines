with rows_read as (
    select * from {{ source('shopify_products', 'publications') }}
),

-- Each sweep reads every publication; the latest sweep's rows are current.
latest as (
    select
        shop_id,
        max(observed_at) as observed_at
    from {{ source('shopify_products', 'publications') }}
    group by shop_id
),

sweeps as (
    select distinct
        publications.shop_id,
        publications.batch_id
    from {{ source('shopify_products', 'publications') }} as publications
    inner join latest
        on
            publications.shop_id = latest.shop_id
            and publications.observed_at = latest.observed_at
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
    rows_read.catalog_status,
    rows_read.batch_id as source_batch_id,
    {{ utc_timestamp('rows_read.observed_at') }} as source_observed_at
from rows_read
inner join sweeps
    on
        rows_read.shop_id = sweeps.shop_id
        and rows_read.batch_id = sweeps.batch_id
