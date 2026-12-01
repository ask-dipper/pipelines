{#- ADR 0067: a source that takes named connections lists each one in
    ANALYTICS_ENABLED_SOURCES as <source>.<name>, and each loads raw_<name>.
    A toolkit source marked meta.connections reads every enabled connection
    at once through union_connections(). -#}

{#- The names of the enabled connections of source_name, sorted. -#}
{% macro enabled_connections(source_name) %}
    {%- set prefix = source_name ~ '.' -%}
    {%- set names = [] -%}
    {%- for listed in env_var('ANALYTICS_ENABLED_SOURCES', '').split(',') | sort if listed.startswith(prefix) -%}
        {%- do names.append(listed[prefix | length:]) -%}
    {%- endfor -%}
    {{- return(names) -}}
{% endmacro %}

{#- The declared source relation base, read from connection name's dataset:
    schema raw_<name>, and on the local target, which attaches each raw file
    as its own database, database raw_<name> too. -#}
{% macro connection_relation(base, name) %}
    {%- set dataset = 'raw_' ~ name -%}
    {%- if base.database != target.database -%}
        {{- return(base.incorporate(path={'database': dataset, 'schema': dataset})) -}}
    {%- endif -%}
    {{- return(base.incorporate(path={'schema': dataset})) -}}
{% endmacro %}

{#- Every enabled connection's rows of source table table_name, with the
    connection's name first as connection and then the table's declared
    columns, in declared order and by name, never by position: dlt orders a
    table's columns as it first sees them, so two connections can differ. A
    connection that has not created the table yet is left out. -#}
{% macro union_connections(source_name, table_name) %}
    {%- set base = source(source_name, table_name) -%}
    {%- if not execute -%}{{- return('select 1 as connection') -}}{%- endif -%}
    {%- set columns = [] -%}
    {%- for node in graph.sources.values() if node.source_name == source_name and node.name == table_name -%}
        {%- for column in node.columns -%}{%- do columns.append(adapter.quote(column)) -%}{%- endfor -%}
    {%- endfor -%}
    {%- set parts = [] -%}
    {%- for name in enabled_connections(source_name) -%}
        {%- set relation = connection_relation(base, name) -%}
        {%- if adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is not none -%}
            {%- do parts.append("select '" ~ name ~ "' as connection, " ~ columns | join(', ') ~ " from " ~ relation) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if not parts -%}
        {{- exceptions.raise_compiler_error("No " ~ source_name ~ " connection has loaded " ~ table_name ~ " yet; load one first, or deselect the models that read it.") -}}
    {%- endif -%}
    {{- return(parts | join('\nunion all\n')) -}}
{% endmacro %}
