{{ config(
    materialized='incremental',
    incremental_strategy=replace_strategy(),
    partition_by=partition_by_day_number('snapshot_day_number'),
    unique_key='snapshot_date',
    on_schema_change='append_new_columns',
    full_refresh=false,
    indexes=[
        {'columns': ['snapshot_date', 'control_score', 'control_status'], 'unique': True}
    ]
) }}

-- One frozen snapshot per day. Running again the same day replaces that day only.
-- full_refresh=false: past snapshots cannot be rebuilt from the sources, so --full-refresh must not drop them.
select
    control_score,
    coalesce(control_status, 'NULL') as control_status,
    document_count,
    total_documents,
    percentage,
    first_issue_date,
    last_issue_date,
    days_span,
    unique_categories,
    unique_countries,
    unique_control_names,
    unique_channels,
    metrics_json,
    created_at,
    snapshot_date,
    unique_key,
    {{ day_number('snapshot_date') }} as snapshot_day_number
from {{ ref('fct_control_scores') }}
