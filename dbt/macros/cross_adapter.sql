{# Cross-adapter JSON / date helpers (Phase 4).
   payload_json / merged_payload are JSON text on both DuckDB and Snowflake;
   RAW also stores a VARIANT copy for ad-hoc Snowflake querying.
   Partial-UPDATE semantics everywhere: absent field = unchanged,
   explicit JSON null = cleared (extraction returns SQL NULL). #}

{% macro json_string(expr, field) %}
    {{ return(adapter.dispatch('json_string', 'sales_analytics')(expr, field)) }}
{% endmacro %}
{% macro duckdb__json_string(expr, field) %}
    json_extract_string({{ expr }}, '$.{{ field }}')
{% endmacro %}
{% macro snowflake__json_string(expr, field) %}
    case when is_null_value(get_path(parse_json({{ expr }}), '{{ field }}'))
         then null
         else get_path(parse_json({{ expr }}), '{{ field }}')::varchar end
{% endmacro %}
{% macro default__json_string(expr, field) %}
    {{ duckdb__json_string(expr, field) }}
{% endmacro %}

{% macro json_typed(expr, field, type) %}
    {{ return(adapter.dispatch('json_typed', 'sales_analytics')(expr, field, type)) }}
{% endmacro %}
{% macro duckdb__json_typed(expr, field, type) %}
    cast(json_extract({{ expr }}, '$.{{ field }}') as {{ type }})
{% endmacro %}
{% macro snowflake__json_typed(expr, field, type) %}
    case when is_null_value(get_path(parse_json({{ expr }}), '{{ field }}'))
         then null
         else get_path(parse_json({{ expr }}), '{{ field }}')::{{ type }} end
{% endmacro %}
{% macro default__json_typed(expr, field, type) %}
    {{ duckdb__json_typed(expr, field, type) }}
{% endmacro %}

{% macro json_date(expr, field) %}
    {{ return(adapter.dispatch('json_date', 'sales_analytics')(expr, field)) }}
{% endmacro %}
{% macro duckdb__json_date(expr, field) %}
    cast(json_extract_string({{ expr }}, '$.{{ field }}') as date)
{% endmacro %}
{% macro snowflake__json_date(expr, field) %}
    case when is_null_value(get_path(parse_json({{ expr }}), '{{ field }}'))
         then null
         else get_path(parse_json({{ expr }}), '{{ field }}')::date end
{% endmacro %}
{% macro default__json_date(expr, field) %}
    {{ duckdb__json_date(expr, field) }}
{% endmacro %}

{% macro json_timestamp(expr, field) %}
    {{ return(adapter.dispatch('json_timestamp', 'sales_analytics')(expr, field)) }}
{% endmacro %}
{% macro duckdb__json_timestamp(expr, field) %}
    cast(json_extract_string({{ expr }}, '$.{{ field }}') as timestamp)
{% endmacro %}
{% macro snowflake__json_timestamp(expr, field) %}
    case when is_null_value(get_path(parse_json({{ expr }}), '{{ field }}'))
         then null
         else to_timestamp_tz(
                  get_path(parse_json({{ expr }}), '{{ field }}')::varchar
              )::timestamp_ntz end
{% endmacro %}
{% macro default__json_timestamp(expr, field) %}
    {{ duckdb__json_timestamp(expr, field) }}
{% endmacro %}

{% macro parse_timestamp(expr) %}
    {{ return(adapter.dispatch('parse_timestamp', 'sales_analytics')(expr)) }}
{% endmacro %}
{% macro duckdb__parse_timestamp(expr) %}
    cast({{ expr }} as timestamp)
{% endmacro %}
{% macro snowflake__parse_timestamp(expr) %}
    to_timestamp_tz({{ expr }}::varchar)::timestamp_ntz
{% endmacro %}
{% macro default__parse_timestamp(expr) %}
    {{ duckdb__parse_timestamp(expr) }}
{% endmacro %}

{# RFC 7396 merge patch over the known flat payload fields of one object.
   DuckDB has json_merge_patch natively. Snowflake has no equivalent, so
   rebuild the object field by field: key present in patch wins (explicit
   null clears), key absent keeps the base value. Returns JSON text. #}
{% macro merge_payload(base, patch, fields) %}
    {{ return(adapter.dispatch('merge_payload', 'sales_analytics')(base, patch, fields)) }}
{% endmacro %}
{% macro duckdb__merge_payload(base, patch, fields) %}
    cast(json_merge_patch(cast({{ base }} as json),
                          cast({{ patch }} as json)) as varchar)
{% endmacro %}
{% macro snowflake__merge_payload(base, patch, fields) %}
    to_json(object_construct_keep_null(
        {%- for f in fields %}
        '{{ f }}',
        case when array_contains('{{ f }}'::variant,
                                 object_keys(parse_json({{ patch }})))
             then get_path(parse_json({{ patch }}), '{{ f }}')
             else get_path(parse_json({{ base }}), '{{ f }}') end
        {{- ',' if not loop.last }}
        {%- endfor %}
    ))
{% endmacro %}
{% macro default__merge_payload(base, patch, fields) %}
    {{ duckdb__merge_payload(base, patch, fields) }}
{% endmacro %}

{% macro year_month(expr) %}
    {{ return(adapter.dispatch('year_month', 'sales_analytics')(expr)) }}
{% endmacro %}
{% macro duckdb__year_month(expr) %}
    strftime({{ expr }}, '%Y-%m')
{% endmacro %}
{% macro snowflake__year_month(expr) %}
    to_char({{ expr }}, 'YYYY-MM')
{% endmacro %}
{% macro default__year_month(expr) %}
    {{ duckdb__year_month(expr) }}
{% endmacro %}

{# prod/local keep the canonical bronze/silver/gold schemas. Any other
   target (dev, staging, ...) is prefixed -- dev_bronze, staging_gold --
   so a dev/staging build can never overwrite prod objects. The raw
   source schema is NOT prefixed: dev reads prod RAW (read-only) and
   writes only its own prefixed schemas. Creating those schemas needs
   CREATE SCHEMA on the database (or pre-create them) for the
   transformer role; prod/local are unaffected. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name in ['prod', 'local'] -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.name }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
