{#
  CI only: copied into macros/ before compiling for BigQuery without a connection.
  The dbt version of this macro asks BigQuery whether the table exists. This one takes the answer from a variable,
  so that both forms of the incremental models are compiled.
#}
{% macro is_incremental() %}
    {{ return(model.config.materialized == 'incremental' and var('compile_as_incremental')) }}
{% endmacro %}
