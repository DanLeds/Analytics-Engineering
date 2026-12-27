{{ config(
    indexes=[
        {'columns': ['issue_month', 'channel_acquisition_id', 'document_category', 'control_name'], 'unique': True},
        {'columns': ['control_name']}
    ]
) }}

with controls as (
    select
        event_control_id,
        control_position,
        document_id,
        control_status,
        control_issue_at,
        {{ first_day_of_month('control_issue_at') }} as issue_month,
        coalesce(control_channel_acquisition_id, 'client na') as channel_acquisition_id,
        coalesce(document_category, 'unknown') as document_category,
        coalesce(control_name, 'unknown') as control_name
    from {{ ref('int_document_controls_enriched') }}
    where {{ lookback_filter('control_issue_at') }}
),

with_status as (
    select
        document_id,
        issue_month,
        channel_acquisition_id,
        document_category,
        control_name,
        {{ document_status('document_id, issue_month, channel_acquisition_id, document_category, control_name') }} as document_status
    from controls
)

select
    issue_month,
    channel_acquisition_id,
    document_category,
    control_name,
    {{ status_counts() }},
    {{ dbt.hash(
        "cast(issue_month as " ~ dbt.type_string() ~ ") || '|' || channel_acquisition_id || '|' || document_category || '|' || control_name"
    ) }} as unique_key
from with_status
group by issue_month, channel_acquisition_id, document_category, control_name
