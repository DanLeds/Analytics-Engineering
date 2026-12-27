{{ config(materialized='view') }}

with controls as (
    select
        event_control_id,
        control_position,
        document_id,
        control_status,
        control_issue_at,
        {{ first_day_of_month('control_issue_at') }} as issue_month,
        coalesce(control_score, 'controlna') as control_score
    from {{ ref('int_document_controls_enriched') }}
    -- start on the first day of a month: a partial first month would distort the growth of the second
    where cast(control_issue_at as date) >= cast({{ dbt.dateadd('month', -12, first_day_of_month(current_day())) }} as date)
),

with_status as (
    select
        document_id,
        issue_month,
        control_score,
        {{ document_status('document_id, issue_month, control_score') }} as document_status
    from controls
),

monthly as (
    select
        issue_month,
        control_score,
        {{ status_counts() }}
    from with_status
    group by issue_month, control_score
),

with_previous as (
    select
        *,
        lag(count_document) over (partition by control_score order by issue_month) as prev_month_count
    from monthly
)

select
    issue_month,
    control_score,
    count_document,
    count_ok,
    count_ko,
    count_na,
    count_null,
    {{ calculate_percentage('count_ok', 'count_document') }} as perc_ok,
    {{ calculate_percentage('count_ko', 'count_document') }} as perc_ko,
    prev_month_count,
    count_document - prev_month_count as mom_change,
    {{ calculate_percentage('count_document - prev_month_count', 'prev_month_count') }} as mom_growth_pct,
    {{ dbt.hash("cast(issue_month as " ~ dbt.type_string() ~ ") || '|' || control_score") }} as unique_key
from with_previous
