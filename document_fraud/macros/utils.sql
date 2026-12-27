{% macro calculate_percentage(numerator, denominator, precision=2) %}
    round(100.0 * ({{ numerator }}) / greatest(({{ denominator }}), 1), {{ precision }})
{% endmacro %}

{#
  The one definition of a document status when several controls apply:
  one KO makes the document KO, otherwise the most recent control decides, the last one listed within an event.
#}
{% macro document_status(partition_by) %}
    case
        when bool_or(control_status = 'KO') over (partition by {{ partition_by }}) then 'KO'
        else first_value(control_status) over (
            partition by {{ partition_by }}
            order by control_issue_at desc, event_control_id desc, control_position desc
        )
    end
{% endmacro %}

{# Counts of documents by status. Needs document_id and document_status, see document_status(). #}
{% macro status_counts(total_alias='count_document') %}
    count(distinct document_id) as {{ total_alias }},
    count(distinct document_id) filter (where document_status = 'OK') as count_ok,
    count(distinct document_id) filter (where document_status = 'KO') as count_ko,
    count(distinct document_id) filter (where document_status = 'NA') as count_na,
    count(distinct document_id) filter (where document_status is null) as count_null
{% endmacro %}

{% macro lookback_filter(date_column, days_var='lookback_days', default_days=730) %}
    {{ date_column }}::date >= current_date - interval '{{ var(days_var, default_days) }} days'
{% endmacro %}
