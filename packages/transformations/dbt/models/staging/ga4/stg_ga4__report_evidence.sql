with source as (
    select * from {{ source('ga4', 'report_evidence') }}
)

select
    source.report,
    source.property_id,
    source.truncation_reasons,
    source.time_zone,
    source.currency_code,
    cast(source.date as date) as report_date,
    cast(source.row_count as bigint) as row_count,
    cast(source.subject_to_thresholding as boolean)
        as is_subject_to_thresholding,
    cast(source.data_loss_from_other_row as boolean)
        as has_data_loss_from_other_row,
    cast(source.sampled as boolean) as is_sampled,
    {{ utc_timestamp('source.observed_at') }} as observed_at
from source
