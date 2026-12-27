{{ config(
    indexes=[
        {'columns': ['control_score', 'control_status']},
        {'columns': ['metrics_json'], 'type': 'gin'}
    ],
    post_hook="{{ analyze_table() }}"
) }}

with by_status as (
    select
        control_score,
        document_status as control_status,
        count(distinct document_id) as document_count,
        cast(min(control_issue_at) as date) as first_issue_date,
        cast(max(control_issue_at) as date) as last_issue_date,
        count(distinct document_category) as unique_categories,
        count(distinct document_issuing_country) as unique_countries,
        count(distinct control_name) as unique_control_names,
        count(distinct control_channel_acquisition_id) as unique_channels
    from {{ ref('int_document_controls_scored') }}
    group by control_score, document_status
),

with_totals as (
    -- a document has a single status per score, so the sum counts each document once
    select
        *,
        cast(sum(document_count) over (partition by control_score) as bigint) as total_documents,
        min(first_issue_date) over (partition by control_score) as score_first_issue_date,
        max(last_issue_date) over (partition by control_score) as score_last_issue_date,
        {{ dbt.datediff('first_issue_date', 'last_issue_date', 'day') }} as days_span
    from by_status
)

select
    control_score,
    control_status,
    document_count,
    total_documents,
    {{ calculate_percentage('document_count', 'total_documents') }} as percentage,
    first_issue_date,
    last_issue_date,
    days_span,
    unique_categories,
    unique_countries,
    unique_control_names,
    unique_channels,
    {{ json_object() }}(
        'metrics', {{ json_object() }}(
            'document_count', document_count,
            'percentage', {{ calculate_percentage('document_count', 'total_documents') }},
            'total_for_score', total_documents
        ),
        'dates', {{ json_object() }}(
            'first_date', first_issue_date,
            'last_date', last_issue_date,
            'days_span', days_span,
            'score_date_range', {{ json_object() }}(
                'first', score_first_issue_date,
                'last', score_last_issue_date
            )
        ),
        'dimensions', {{ json_object() }}(
            'categories', unique_categories,
            'countries', unique_countries,
            'control_names', unique_control_names,
            'channels', unique_channels
        )
    ) as metrics_json,
    {{ utc_now() }} as created_at,
    {{ current_day() }} as snapshot_date,
    {{ dbt.hash(
        "control_score || '|' || coalesce(control_status, 'NULL') || '|' || cast(" ~ current_day() ~ " as " ~ dbt.type_string() ~ ")"
    ) }} as unique_key
from with_totals
