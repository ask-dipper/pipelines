{#- ADR 0067 / ADR 0069: a source that takes named connections lists each one in
    ANALYTICS_ENABLED_SOURCES as <source>.<name>, and each loads
    raw_<source>_<name>. A toolkit source marked meta.connections reads every
    enabled connection at once through union_connections(). -#}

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
    schema raw_<source_name>_<name>, and on the local target with DBT_RAW_ROOT,
    which attaches each raw file as its own database, database
    raw_<source_name>_<name> too. -#}
{% macro connection_relation(source_name, base, name) %}
    {%- set dataset = 'raw_' ~ source_name ~ '_' ~ name -%}
    {%- if target.name == 'local' and env_var('DBT_RAW_ROOT', '') -%}
        {{- return(base.incorporate(path={'database': dataset, 'schema': dataset})) -}}
    {%- endif -%}
    {{- return(base.incorporate(path={'schema': dataset})) -}}
{% endmacro %}

{#- Every enabled connection's rows of source table table_name, with the
    connection's name first as connection and then the table's declared
    columns, in declared order and by name, never by position: dlt orders a
    table's columns as it first sees them, so two connections can differ.
    Columns are named unquoted, as every staging model reads raw columns:
    Snowflake folds them to upper case, which a quoted name would miss. A
    connection that has not created the table yet is left out. When none has,
    it reads the first connection's, so a run fails as for any missing source
    table, and the build after loads leaves the model out first. -#}
{% macro union_connections(source_name, table_name) %}
    {%- set base = source(source_name, table_name) -%}
    {%- if not execute -%}{{- return('select 1 as connection') -}}{%- endif -%}
    {%- set columns = [] -%}
    {%- for node in graph.sources.values() if node.source_name == source_name and node.name == table_name -%}
        {%- for column in node.columns -%}{%- do columns.append(column) -%}{%- endfor -%}
    {%- endfor -%}
    {%- set names = enabled_connections(source_name) -%}
    {%- set parts = [] -%}
    {%- for name in names -%}
        {%- set relation = connection_relation(source_name, base, name) -%}
        {%- if adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is not none -%}
            {%- do parts.append(_connection_select(name, columns, relation)) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if not parts -%}
        {%- set first = names[0] if names else '' -%}
        {%- set relation = connection_relation(source_name, base, first) if names else base -%}
        {%- do parts.append(_connection_select(first, columns, relation)) -%}
    {%- endif -%}
    {{- return(parts | join('\nunion all\n')) -}}
{% endmacro %}

{% macro _connection_select(name, columns, relation) %}
    {{- return("select '" ~ name ~ "' as connection, " ~ columns | join(', ') ~ " from " ~ relation) -}}
{% endmacro %}
