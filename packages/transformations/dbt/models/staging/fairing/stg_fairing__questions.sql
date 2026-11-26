-- One row per Fairing question as it is now; each load replaces the list.
with source as (
    select * from {{ source('fairing', 'questions') }}
)

select
    cast(source.id as bigint) as question_id,
    source.prompt,
    source.type as question_type,
    source.customer_type,
    source.frequency_type,
    cast(source.allow_other as boolean) as allows_other,
    source.other_placeholder,
    cast(source.max_responses as bigint) as max_answers,
    cast(source.randomize_responses as boolean) as randomizes_options,
    source.submit_text,
    source.responses as answer_options,
    {{ utc_timestamp('source.inserted_at') }} as inserted_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    {{ utc_timestamp('source.published_at') }} as published_at
from source
