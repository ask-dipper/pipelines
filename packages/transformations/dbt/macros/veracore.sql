{#- A quantity from a VeraCore Dynamic Reporting report, which sends every
    value as text and may group thousands with commas. Text that is not a
    number fails the model rather than reading as none. -#}
{% macro veracore_report_number(column) -%}
    cast(replace({{ column }}, ',', '') as decimal(38, 9))
{%- endmacro %}
