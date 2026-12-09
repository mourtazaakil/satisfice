{#- Models land in the schema named by their folder (staging, core, mart), not in <target schema>_<folder>. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}

{#- Pre-hook of every incremental model: drops the partition being rebuilt, so a rerun of a day overwrites it. -#}
{% macro delete_ds_partition() %}
  {% if is_incremental() %}delete from {{ this }} where ds = '{{ var("ds") }}'::date{% endif %}
{% endmacro %}
