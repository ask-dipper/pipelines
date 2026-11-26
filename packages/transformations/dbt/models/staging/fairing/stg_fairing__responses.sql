-- One row per Fairing survey response at its latest state. Raw holds only
-- responses Fairing still has: each load of response_ids deletes the rest.
with source as (
    select * from {{ source('fairing', 'responses') }}
)

select
    source.id as response_id,
    cast(source.question_id as bigint) as question_id,
    source.question as question_prompt,
    source.question_type,
    source.response as answer,
    cast(source.response_id as bigint) as answer_option_id,
    cast(source.other as boolean) as is_other,
    source.other_response as other_answer,
    source.available_responses as answer_options,
    cast(source.response_position as bigint) as answer_position,
    cast(source.submit_delta as bigint) as submit_delay_ms,
    cast(source.clarification_question as boolean) as is_clarification,
    source.referring_question,
    cast(source.referring_question_id as bigint) as referring_question_id,
    source.referring_question_response as referring_answer,
    cast(source.referring_question_response_id as bigint)
        as referring_answer_option_id,
    source.original_response as original_answer,
    {{ utc_timestamp('source.inserted_at') }} as inserted_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    {{ utc_timestamp('source.response_provided_at') }} as answered_at,
    source.customer_id,
    cast(source.customer_order_count as bigint) as customer_order_count,
    source.email,
    source.order_id,
    source.order_number,
    source.order_platform,
    source.order_source,
    cast(source.order_total as decimal(38, 9)) as order_total_amount,
    cast(source.order_total_usd as decimal(38, 9)) as order_total_usd_amount,
    source.order_currency_code as currency_code,
    source.coupon_code,
    source.coupon_amount as coupon_value,
    source.coupon_type,
    source.landing_page_path,
    source.referring_site,
    source.utm_campaign,
    source.utm_content,
    source.utm_medium,
    source.utm_source,
    source.utm_term
from source
