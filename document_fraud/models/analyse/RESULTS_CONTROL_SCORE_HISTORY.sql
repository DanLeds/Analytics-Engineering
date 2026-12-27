{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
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
    unique_key
from {{ ref('RESULTS_CONTROL_SCORE_2') }}
