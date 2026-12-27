{{ config(
    indexes=[
        {'columns': ['control_score'], 'unique': True},
        {'columns': ['metrics_json'], 'type': 'gin'}
    ],
    post_hook="{{ analyze_table() }}"
) }}

with by_score as (
    select
        control_score,
        {{ status_counts('total_documents') }},
        cast(min(control_issue_at) as date) as first_issue_date,
        cast(max(control_issue_at) as date) as last_issue_date,
        count(distinct document_category) as unique_categories,
        count(distinct document_issuing_country) as unique_countries
    from {{ ref('int_document_controls_scored') }}
    group by control_score
),

with_percentages as (
    select
        *,
        {{ calculate_percentage('count_ok', 'total_documents') }} as perc_ok,
        {{ calculate_percentage('count_ko', 'total_documents') }} as perc_ko,
        {{ calculate_percentage('count_na', 'total_documents') }} as perc_na,
        {{ calculate_percentage('count_null', 'total_documents') }} as perc_null,
        {{ dbt.datediff('first_issue_date', 'last_issue_date', 'day') }} as days_span
    from by_score
)

select
    control_score,
    total_documents,
    count_ok,
    perc_ok,
    count_ko,
    perc_ko,
    count_na,
    perc_na,
    count_null,
    perc_null,
    first_issue_date,
    last_issue_date,
    days_span,
    unique_categories,
    unique_countries,
    {{ json_object() }}(
        'counts', {{ json_object() }}(
            'ok', count_ok, 'ko', count_ko, 'na', count_na, 'null', count_null, 'total', total_documents
        ),
        'percentages', {{ json_object() }}(
            'ok_pct', perc_ok, 'ko_pct', perc_ko, 'na_pct', perc_na, 'null_pct', perc_null
        ),
        'metadata', {{ json_object() }}(
            'first_date', first_issue_date,
            'last_date', last_issue_date,
            'days_span', days_span,
            'unique_categories', unique_categories,
            'unique_countries', unique_countries
        )
    ) as metrics_json,
    {{ utc_now() }} as created_at,
    {{ current_day() }} as snapshot_date
from with_percentages
