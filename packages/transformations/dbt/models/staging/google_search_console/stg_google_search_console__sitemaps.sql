with source as (
    select * from {{ source('google_search_console', 'sitemaps') }}
)

select
    source.site_url,
    source.path as sitemap_url,
    source.type as sitemap_type,
    cast(source.is_sitemaps_index as boolean) as is_sitemaps_index,
    cast(source.is_pending as boolean) as is_pending,
    {{ utc_timestamp('source.last_submitted') }} as last_submitted_at,
    {{ utc_timestamp('source.last_downloaded') }} as last_downloaded_at,
    cast(source.warnings as bigint) as warning_count,
    cast(source.errors as bigint) as error_count
from source
