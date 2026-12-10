with source as (
    select * from {{ source('tiktok_ads', 'videos') }}
)

select
    source.video_id,
    source.material_id,
    source.file_name,
    source.format as file_format,
    cast(source.duration as decimal(38, 9)) as duration_seconds,
    cast(source.width as bigint) as width_pixels,
    cast(source.height as bigint) as height_pixels,
    cast(source.bit_rate as bigint) as bit_rate,
    cast(source.size as bigint) as file_size_bytes,
    source.signature as file_md5,
    source.video_cover_url,
    source.preview_url,
    cast(source.displayable as boolean) as is_displayable,
    {{ utc_timestamp_from_text('source.create_time') }} as created_at,
    {{ utc_timestamp_from_text('source.modify_time') }} as updated_at
from source
