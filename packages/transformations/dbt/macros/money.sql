{#-
  A text count of micros (millionths of a currency unit) as an exact amount.
  Multiplying keeps the result a decimal; DuckDB's division returns a double.
-#}
{% macro micros_amount(column) -%}
    cast(cast({{ column }} as decimal(29, 0)) * 0.000001 as decimal(38, 9))
{%- endmacro %}
