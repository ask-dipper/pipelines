with source as (
    select * from {{ source('veracore', 'offers') }}
)

select
    source.id as offer_id,
    source.title as offer_title,
    source.unit_of_measure,
    source.bill_of_materials_type,
    source.category_paths,
    source.custom_categories,
    cast(source.status__start_date as timestamp) as orderable_from,
    cast(source.status__end_date as timestamp) as orderable_until,
    cast(source.offer_created_server_date_time as timestamp)
        as created_at_server_time,
    lower(source.status__inactive__indicator) in ('1', 'true') as is_inactive
from source
