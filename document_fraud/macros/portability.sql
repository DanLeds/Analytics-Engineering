{#
  Everything that is written differently on Postgres and on BigQuery is in this file.
  The models only use standard SQL, dbt cross-database macros (dbt.dateadd, dbt.hash...) and these macros.
#}

{# The day the models consider as today. Unit tests replace it with a fixed date. #}
{% macro current_day() %}current_date{% endmacro %}

{% macro days_before(date_expression, days) -%}
    cast({{ dbt.dateadd('day', -(days | int), date_expression) }} as date)
{%- endmacro %}

{% macro first_day_of_month(date_expression) -%}
    cast({{ dbt.date_trunc('month', date_expression) }} as date)
{%- endmacro %}

{# Current time in UTC, without a time zone on Postgres. #}
{% macro utc_now() %}{{ return(adapter.dispatch('utc_now', 'document_fraud')()) }}{% endmacro %}
{% macro default__utc_now() %}now() at time zone 'UTC'{% endmacro %}
{% macro bigquery__utc_now() %}current_timestamp(){% endmacro %}

{# One row per day, bounds included, in a column named date_day. #}
{% macro date_series(first_day, last_day) %}{{ return(adapter.dispatch('date_series', 'document_fraud')(first_day, last_day)) }}{% endmacro %}
{% macro default__date_series(first_day, last_day) %}
select cast(spine.date_day as date) as date_day
from generate_series({{ first_day }}, {{ last_day }}, interval '1 day') as spine (date_day)
{% endmacro %}
{% macro bigquery__date_series(first_day, last_day) %}
select date_day
from unnest(generate_date_array({{ first_day }}, {{ last_day }})) as date_day
{% endmacro %}

{#
  Text value of a key in a JSON object, or in the item at the given index (from 0) of a JSON array.
  The value must be a string, a number or a boolean: BigQuery returns null for a nested object.
  On BigQuery, the column can be JSON, or a STRING that contains JSON.
#}
{% macro json_text(json_column, key, index=none) %}{{ return(adapter.dispatch('json_text', 'document_fraud')(json_column, key, index)) }}{% endmacro %}
{% macro default__json_text(json_column, key, index) -%}
    {{ json_column }}{% if index is not none %} -> {{ index }}{% endif %} ->> '{{ key }}'
{%- endmacro %}
{% macro bigquery__json_text(json_column, key, index) -%}
    json_value({{ json_column }}, '${% if index is not none %}[{{ index }}]{% endif %}.{{ key }}')
{%- endmacro %}

{#
  Joins each row to the items of a JSON array: <alias>.item and <alias>.item_position, from 1.
  A row whose column is null, empty or not an array is kept, with null in both.
#}
{% macro left_join_json_array(json_column, alias) %}{{ return(adapter.dispatch('left_join_json_array', 'document_fraud')(json_column, alias)) }}{% endmacro %}
{% macro default__left_join_json_array(json_column, alias) -%}
    left join
        lateral jsonb_array_elements(
            case when jsonb_typeof({{ json_column }}) = 'array' then {{ json_column }} end
        ) with ordinality as {{ alias }} (item, item_position)
        on true
{%- endmacro %}
{% macro bigquery__left_join_json_array(json_column, alias) -%}
    left join
        unnest(
            array(
                select as struct
                    item,
                    item_offset + 1 as item_position
                from unnest(json_query_array({{ json_column }})) as item with offset as item_offset
            )
        ) as {{ alias }}
{%- endmacro %}

{# Name of the function that builds a JSON object from a list of keys and values. #}
{% macro json_object() %}{{ return(adapter.dispatch('json_object', 'document_fraud')()) }}{% endmacro %}
{% macro default__json_object() %}jsonb_build_object{% endmacro %}
{% macro bigquery__json_object() %}json_object{% endmacro %}

{# Refreshes the planner statistics. BigQuery does it on its own. #}
{% macro analyze_table() %}{% if target.type == 'postgres' %}analyze {{ this }}{% endif %}{% endmacro %}

{#
  Incremental models replace whole days. Postgres deletes the reloaded rows, then inserts them. BigQuery replaces
  whole partitions with copy jobs, because row updates (DML) need a billing account.
#}
{% macro replace_strategy() %}
    {{ return('insert_overwrite' if target.type == 'bigquery' else 'delete+insert') }}
{% endmacro %}

{# Days since 1970-01-01, the key of these partitions. #}
{% macro day_number(date_expression) -%}
    {{ dbt.datediff("cast('1970-01-01' as date)", date_expression, 'day') }}
{%- endmacro %}

{#
  Partitions on a day number, not on a date: without a billing account, BigQuery silently drops date partitions
  older than 60 days. The range goes from 2019-04-14 to 2046-08-29, 10,000 days, the most a table can have.
#}
{% macro partition_by_day_number(column_name) %}
    {% if target.type == 'bigquery' %}
        {{ return({
            'field': column_name,
            'data_type': 'int64',
            'range': {'start': 18000, 'end': 28000, 'interval': 1},
            'copy_partitions': true
        }) }}
    {% endif %}
    {{ return(none) }}
{% endmacro %}
