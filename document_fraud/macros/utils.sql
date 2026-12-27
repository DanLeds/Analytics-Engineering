{% macro calculate_percentage(numerator, denominator, precision=2) %}
    round(cast(100 * ({{ numerator }}) as numeric) / greatest(({{ denominator }}), 1), {{ precision }})
{% endmacro %}

{#
  The one definition of a document status when several controls apply:
  one KO makes the document KO, otherwise the most recent control decides, the last one listed within an event.
#}
{% macro document_status(partition_by) %}
    case
        when max(case when control_status = 'KO' then 1 else 0 end) over (partition by {{ partition_by }}) = 1 then 'KO'
        else first_value(control_status) over (
            partition by {{ partition_by }}
            order by control_issue_at desc, event_control_id desc, control_position desc
        )
    end
{% endmacro %}

{# Counts of documents by status. Needs document_id and document_status, see document_status(). #}
{% macro status_counts(total_alias='count_document') %}
    count(distinct document_id) as {{ total_alias }},
    count(distinct case when document_status = 'OK' then document_id end) as count_ok,
    count(distinct case when document_status = 'KO' then document_id end) as count_ko,
    count(distinct case when document_status = 'NA' then document_id end) as count_na,
    count(distinct case when document_status is null then document_id end) as count_null
{% endmacro %}

{% macro lookback_filter(date_column, days_var='lookback_days', default_days=730) %}
    cast({{ date_column }} as date) >= {{ days_before(current_day(), var(days_var, default_days)) }}
{% endmacro %}
