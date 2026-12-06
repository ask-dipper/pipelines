{#- Instants are stored as UTC timestamps without a zone; dates are local. -#}

{% macro utc_timestamp(column) %}
    {{ return(adapter.dispatch('utc_timestamp')(column)) }}
{% endmacro %}

{% macro duckdb__utc_timestamp(column) %}
    timezone('UTC', {{ column }})
{% endmacro %}

{% macro snowflake__utc_timestamp(column) %}
    cast(convert_timezone('UTC', {{ column }}) as timestamp_ntz)
{% endmacro %}

{% macro default__utc_timestamp(column) %}
    {{ exceptions.raise_compiler_error('utc_timestamp has no implementation for ' ~ adapter.type()) }}
{% endmacro %}

{#- Raw text as a UTC timestamp. Text whose time ends in an offset, such as
    2026-01-02T10:00:00-05:00 or ...Z, is that instant; text without one is
    UTC already. Neither reads the session's zone: staging models are views,
    which run in each reader's session. try_cast leaves text that is no time
    empty instead of failing. -#}
{% macro utc_timestamp_from_text(column, try_cast=false) %}
    {{ return(adapter.dispatch('utc_timestamp_from_text')(column, try_cast)) }}
{% endmacro %}

{#- A time of day followed by Z or a +hh, +hhmm or +hh:mm offset. -#}
{% macro _offset_pattern() %}
    {{- return('[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]*)?)? ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$') -}}
{% endmacro %}

{% macro duckdb__utc_timestamp_from_text(column, try_cast) %}
    {%- set cast = 'try_cast' if try_cast else 'cast' -%}
    case
        when regexp_matches({{ column }}, '{{ _offset_pattern() }}')
            then timezone('UTC', {{ cast }}({{ column }} as timestamptz))
        else {{ cast }}({{ column }} as timestamp)
    end
{% endmacro %}

{% macro snowflake__utc_timestamp_from_text(column, try_cast) %}
    {%- set prefix = 'try_' if try_cast else '' -%}
    case
        when regexp_like({{ column }}, '.*{{ _offset_pattern() }}')
            then cast(convert_timezone('UTC', {{ prefix }}to_timestamp_tz({{ column }})) as timestamp_ntz)
        else {{ prefix }}to_timestamp_ntz({{ column }})
    end
{% endmacro %}

{% macro default__utc_timestamp_from_text(column, try_cast) %}
    {{ exceptions.raise_compiler_error('utc_timestamp_from_text has no implementation for ' ~ adapter.type()) }}
{% endmacro %}

{% macro local_date(utc_column, time_zone) %}
    {{ return(adapter.dispatch('local_date')(utc_column, time_zone)) }}
{% endmacro %}

{% macro duckdb__local_date(utc_column, time_zone) %}
    cast(timezone('{{ time_zone }}', timezone('UTC', {{ utc_column }})) as date)
{% endmacro %}

{% macro snowflake__local_date(utc_column, time_zone) %}
    cast(convert_timezone('UTC', '{{ time_zone }}', {{ utc_column }}) as date)
{% endmacro %}

{% macro default__local_date(utc_column, time_zone) %}
    {{ exceptions.raise_compiler_error('local_date has no implementation for ' ~ adapter.type()) }}
{% endmacro %}

{#-
  Reporting dates use the client's zone from client.yaml.
  analytics-dbt sets the variable; it has no default, so a run without the
  client configuration fails instead of using another client's calendar.
-#}
{% macro reporting_time_zone() %}
    {{- return(env_var('ANALYTICS_REPORTING_TIME_ZONE')) -}}
{% endmacro %}
