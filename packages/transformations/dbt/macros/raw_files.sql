{#-
  ADR 0029: on the local DuckDB target, attach each source's raw file read-only.
  A source names its file in meta.raw_file, relative to DBT_RAW_ROOT, and its
  database alias in `database`. A missing file is never created; the run fails
  only when a selected node reads that source.
  ADR 0067: a source marked meta.connections reads each enabled connection's
  file, <source>_<name>/local/<source>_<name>.duckdb, as database
  raw_<source>_<name>. A connection whose
  file is missing is left out of union_connections() instead.
-#}
{% macro attach_raw_files() %}
  {%- set root = env_var('DBT_RAW_ROOT', '') -%}
  {%- if not execute or target.name != 'local' or not root -%}{{ return('') }}{%- endif -%}
  {%- set files = {} -%}
  {%- set optional = {} -%}
  {%- for source in graph.sources.values() if source.meta.get('connections') -%}
    {%- for name in enabled_connections(source.source_name) -%}
      {%- set stem = source.source_name ~ '_' ~ name -%}
      {%- do optional.update({'raw_' ~ stem: root ~ '/' ~ stem ~ '/local/' ~ stem ~ '.duckdb'}) -%}
    {%- endfor -%}
  {%- endfor -%}
  {%- do files.update(optional) -%}
  {%- for source in graph.sources.values() if source.database != target.database and not source.meta.get('connections') -%}
    {%- if not source.meta.get('raw_file') -%}
      {{ exceptions.raise_compiler_error("Source " ~ source.source_name ~ " reads database " ~ source.database ~ " but names no meta.raw_file") }}
    {%- endif -%}
    {%- do files.update({source.database: root ~ '/' ~ source.meta.raw_file}) -%}
  {%- endfor -%}
  {%- set missing = {} -%}
  {%- for alias, path in files.items() -%}
    {%- set quoted = "'" ~ path | replace("'", "''") ~ "'" -%}
    {%- if run_query("select count(*) from glob(" ~ quoted ~ ")").columns[0].values()[0] > 0 -%}
      {%- do run_query("attach if not exists " ~ quoted ~ " as " ~ adapter.quote(alias) ~ " (read_only)") -%}
    {%- elif alias not in optional -%}
      {%- do missing.update({alias: path}) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if missing -%}
    {#- Walk upstream from the selection; appended ids extend the loop. -#}
    {%- set queue = selected_resources | list -%}
    {%- set seen = {} -%}
    {%- for unique_id in queue if unique_id not in seen -%}
      {%- do seen.update({unique_id: true}) -%}
      {%- set source = graph.sources.get(unique_id) -%}
      {%- if source and source.database in missing -%}
        {{ exceptions.raise_compiler_error("Raw file for source " ~ source.source_name ~ " is missing: " ~ missing[source.database] ~ ". Load it on the local stack first, or deselect the models that read it.") }}
      {%- endif -%}
      {%- set node = graph.nodes.get(unique_id) -%}
      {%- if node -%}{%- do queue.extend(node.depends_on.nodes) -%}{%- endif -%}
    {%- endfor -%}
  {%- endif -%}
{% endmacro %}
