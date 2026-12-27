{{ config(
    indexes=[
        {'columns': ['control_score', 'control_status']},
        {'columns': ['metrics_json'], 'type': 'gin'}
    ],
    post_hook="ANALYZE {{ this }}"
) }}

with by_status as (
    select
        control_score,
        document_status as control_status,
        count(distinct document_id) as document_count,
        min(control_issue_at)::date as first_issue_date,
        max(control_issue_at)::date as last_issue_date,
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
        (sum(document_count) over (partition by control_score))::bigint as total_documents,
        min(first_issue_date) over (partition by control_score) as score_first_issue_date,
        max(last_issue_date) over (partition by control_score) as score_last_issue_date,
        last_issue_date - first_issue_date as days_span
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
    jsonb_build_object(
        'metrics', jsonb_build_object(
            'document_count', document_count,
            'percentage', {{ calculate_percentage('document_count', 'total_documents') }},
            'total_for_score', total_documents
        ),
        'dates', jsonb_build_object(
            'first_date', first_issue_date,
            'last_date', last_issue_date,
            'days_span', days_span,
            'score_date_range', jsonb_build_object(
                'first', score_first_issue_date,
                'last', score_last_issue_date
            )
        ),
        'dimensions', jsonb_build_object(
            'categories', unique_categories,
            'countries', unique_countries,
            'control_names', unique_control_names,
            'channels', unique_channels
        )
    ) as metrics_json,
    now() at time zone 'UTC' as created_at,
    current_date as snapshot_date,
    md5(
        control_score || '|' || coalesce(control_status, 'NULL') || '|' || current_date::text
    ) as unique_key
from with_totals
