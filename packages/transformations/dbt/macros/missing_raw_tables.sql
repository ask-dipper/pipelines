{#- The toolkit's raw tables that have not loaded yet, for dbt_build and
    dbt_check: a source turned on before its first load, or a table its loader
    has not created. Only sources of the toolkit's own staging are checked, so
    a client's own sources still fail the build when missing. When ``renames``
    are given, checks first whether any enabled source still has an unmigrated
    legacy schema (or legacy local DuckDB file) and prints
    "analytics-pending-migration <source> <old_schema> <new_schema>". Prints
    "analytics-missing-raw source:<source>.<table>" for each missing table,
    then "analytics-skipped-model <unique_id>" for each toolkit model built on
    one, which the build leaves out. Prints nothing when every table is there.
    A source marked meta.connections (ADR 0067) is checked in each enabled
    connection's raw_<source>_<name>, and its table is missing only when no
    connection has it: union_connections() leaves the others out. With
    ``views``, first prints "analytics-present-view <unique_id>" for each of
    the project's views already in the warehouse, which a build after loads
    may leave in place (ADR 0079), "analytics-present-table <unique_id>" for
    each table, and "analytics-raw-loaded <unique_id> <mark>" for each source
    whose raw datasets all keep a load log (ADR 0086). -#}

{% macro analytics_missing_raw_tables(renames=[], views=false) %}
    {%- if not execute -%}{{ return('') }}{%- endif -%}
    {#- run-operation runs no on-run-start hook; attach the local raw files
        the way a build does first. -#}
    {%- do attach_raw_files() -%}
    {%- do analytics_check_pending_migrations(renames) -%}
    {%- if views -%}
        {%- do analytics_present_views() -%}
        {%- do analytics_raw_loads() -%}
    {%- endif -%}
    {%- set missing = [] -%}
    {%- for source in graph.sources.values() if source.package_name == 'analytics_toolkit' -%}
        {%- set found = analytics_raw_table_found(source) -%}
        {%- if not found -%}
            {%- do missing.append(source.unique_id) -%}
            {{- print('analytics-missing-raw source:' ~ source.source_name ~ '.' ~ source.name) -}}
        {%- endif -%}
    {%- endfor -%}
    {%- if not missing -%}{{ return('') }}{%- endif -%}
    {%- set children = {} -%}
    {%- for node in graph.nodes.values() if node.package_name == 'analytics_toolkit' -%}
        {%- for parent in node.depends_on.nodes -%}
            {%- do children.setdefault(parent, []).append(node.unique_id) -%}
        {%- endfor -%}
    {%- endfor -%}
    {#- Walk downstream; appended ids extend the loop. -#}
    {%- set queue = missing | list -%}
    {%- set seen = {} -%}
    {%- for unique_id in queue if unique_id not in seen -%}
        {%- do seen.update({unique_id: true}) -%}
        {%- if unique_id.startswith('model.') -%}
            {{- print('analytics-skipped-model ' ~ unique_id) -}}
        {%- endif -%}
        {%- do queue.extend(children.get(unique_id, [])) -%}
    {%- endfor -%}
{% endmacro %}

{#- Check each declared schema rename against the active warehouse (or local
    raw files under DBT_RAW_ROOT) and print any legacy schema still present. -#}
{% macro analytics_check_pending_migrations(renames) %}
    {%- if not renames -%}{{ return('') }}{%- endif -%}
    {%- set root = env_var('DBT_RAW_ROOT', '') -%}
    {%- set local_files = (target.name == 'local' and root != '') -%}
    {%- for rename in renames -%}
        {%- set found = false -%}
        {%- set old_escaped = rename.old_schema | replace("'", "''") -%}
        {%- set new_escaped = rename.new_schema | replace("'", "''") -%}
        {%- if local_files -%}
            {%- if rename.old_target -%}
                {%- set legacy_path = root ~ '/' ~ rename.old_target ~ '/local/' ~ rename.old_target ~ '.duckdb' -%}
                {%- set path_escaped = legacy_path | replace("'", "''") -%}
                {%- if run_query("select count(*) from glob('" ~ path_escaped ~ "')").columns[0].values()[0] > 0 -%}
                    {%- set found = true -%}
                {%- endif -%}
            {%- endif -%}
            {%- if not found -%}
                {%- set target_stem = rename.get('new_target') or (rename.source | replace('.', '_')) -%}
                {%- set canonical_path = root ~ '/' ~ target_stem ~ '/local/' ~ target_stem ~ '.duckdb' -%}
                {%- set canonical_escaped = canonical_path | replace("'", "''") -%}
                {%- if run_query("select count(*) from glob('" ~ canonical_escaped ~ "')").columns[0].values()[0] > 0 -%}
                    {%- do run_query("attach if not exists '" ~ canonical_escaped ~ "' as " ~ adapter.quote(rename.new_schema) ~ " (read_only)") -%}
                {%- endif -%}
                {%- set query = "select count(*) from information_schema.schemata where lower(catalog_name) = lower('" ~ new_escaped ~ "') and lower(schema_name) = lower('" ~ old_escaped ~ "')" -%}
                {%- if run_query(query).columns[0].values()[0] > 0 -%}
                    {%- set found = true -%}
                {%- endif -%}
            {%- endif -%}
        {%- else -%}
            {%- set db_escaped = target.database | replace("'", "''") -%}
            {%- set query = "select count(*) from information_schema.schemata where lower(catalog_name) = lower('" ~ db_escaped ~ "') and lower(schema_name) = lower('" ~ old_escaped ~ "')" -%}
            {%- if run_query(query).columns[0].values()[0] > 0 -%}
                {%- set found = true -%}
            {%- endif -%}
        {%- endif -%}
        {%- if found -%}
            {{- print('analytics-pending-migration ' ~ rename.source ~ ' ' ~ rename.old_schema ~ ' ' ~ rename.new_schema) -}}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}

{#- Whether source's raw table exists: in its own relation, or for a source
    marked meta.connections, in any enabled connection's. -#}
{% macro analytics_raw_table_found(source) %}
    {%- set base = api.Relation.create(database=source.database, schema=source.schema, identifier=source.identifier) -%}
    {%- set relations = [base] -%}
    {%- if source.meta.get('connections') -%}
        {%- set relations = [] -%}
        {%- for name in enabled_connections(source.source_name) -%}
            {%- do relations.append(connection_relation(source.source_name, base, name)) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- for relation in relations -%}
        {%- if adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is not none -%}
            {{- return(true) -}}
        {%- endif -%}
    {%- endfor -%}
    {{- return(false) -}}
{% endmacro %}

{#- Print each enabled view model that is a view in the warehouse, and each
    table or incremental model that is a table there. dbt lists each schema
    once and caches it. -#}
{% macro analytics_present_views() %}
    {%- for node in graph.nodes.values() if node.resource_type == 'model' and node.config.materialized in ('view', 'table', 'incremental') -%}
        {%- set relation = adapter.get_relation(database=node.database, schema=node.schema, identifier=node.alias) -%}
        {%- if relation is not none and node.config.materialized == 'view' and relation.is_view -%}
            {{- print('analytics-present-view ' ~ node.unique_id) -}}
        {%- elif relation is not none and node.config.materialized != 'view' and relation.is_table -%}
            {{- print('analytics-present-table ' ~ node.unique_id) -}}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}

{#- Print each source's load mark: for each raw dataset it reads, the last
    load dlt recorded in the dataset's _dlt_loads and how many it has
    recorded, then how many rows the source's raw tables hold. dlt records a
    load when its rows are written, and a load may delete rows afterwards, as
    when it prunes the records its source no longer lists; the row count
    shows that. So a source whose mark is unchanged holds the rows it held.
    A source with a dataset that keeps no such log, as one dlt does not
    write, prints nothing: a build counts it as changed (ADR 0086). Each
    dataset's log is read once, and every table is counted in one query. -#}
{% macro analytics_raw_loads() %}
    {%- set marks = {} -%}
    {%- set loaded = {} -%}
    {%- set counted = [] -%}
    {%- for source in graph.sources.values() -%}
        {%- set base = api.Relation.create(database=source.database, schema=source.schema, identifier=source.identifier) -%}
        {%- set relations = [base] -%}
        {%- if source.meta.get('connections') -%}
            {%- set relations = [] -%}
            {%- for name in enabled_connections(source.source_name) -%}
                {%- do relations.append(connection_relation(source.source_name, base, name)) -%}
            {%- endfor -%}
        {%- endif -%}
        {%- set found = [] -%}
        {%- for relation in relations -%}
            {%- set dataset = relation.database ~ '.' ~ relation.schema -%}
            {%- if dataset not in marks -%}
                {%- do marks.update({dataset: analytics_raw_load_mark(relation)}) -%}
            {%- endif -%}
            {%- if marks[dataset] -%}
                {%- do found.append(dataset ~ '=' ~ marks[dataset]) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- if found and found | length == relations | length -%}
            {%- do loaded.update({source.unique_id: found | join(',')}) -%}
            {%- for relation in relations -%}
                {%- if adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is not none -%}
                    {%- do counted.append("select '" ~ source.unique_id ~ "' as id, count(*) as n from " ~ relation) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {%- set rows = {} -%}
    {%- if counted -%}
        {%- set query = 'select id, sum(n) from (' ~ counted | join(' union all ') ~ ') as counted group by id' -%}
        {%- for row in run_query(query).rows -%}
            {%- do rows.update({row[0]: row[1] | int}) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- for id, mark in loaded.items() -%}
        {{- print('analytics-raw-loaded ' ~ id ~ ' ' ~ mark ~ ';rows=' ~ rows.get(id, '')) -}}
    {%- endfor -%}
{% endmacro %}

{#- The load mark of the raw dataset that holds relation, or '' when the
    dataset keeps no load log. -#}
{% macro analytics_raw_load_mark(relation) %}
    {%- set loads = adapter.get_relation(database=relation.database, schema=relation.schema, identifier='_dlt_loads') -%}
    {%- if loads is none -%}{{- return('') -}}{%- endif -%}
    {%- set row = run_query('select max(load_id), count(*) from ' ~ loads).rows[0] -%}
    {{- return(row[0] ~ ':' ~ row[1]) -}}
{% endmacro %}
