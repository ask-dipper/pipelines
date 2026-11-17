{#- One text value from a raw JSON object; null when the key or object is. -#}

{% macro json_text(column, key) %}
    {{ return(adapter.dispatch('json_text')(column, key)) }}
{% endmacro %}

{% macro duckdb__json_text(column, key) %}
    {{ column }} ->> '{{ key }}'
{% endmacro %}

{% macro snowflake__json_text(column, key) %}
    cast(get({{ column }}, '{{ key }}') as varchar)
{% endmacro %}

{% macro default__json_text(column, key) %}
    {{ exceptions.raise_compiler_error('json_text has no implementation for ' ~ adapter.type()) }}
{% endmacro %}
