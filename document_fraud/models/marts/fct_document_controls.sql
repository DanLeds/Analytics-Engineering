{{ config(
    materialized='incremental',
    incremental_strategy=replace_strategy(),
    partition_by=partition_by_day_number('control_receipt_day_number'),
    unique_key='event_control_id',
    on_schema_change='append_new_columns',
    indexes=[
        {'columns': ['control_id']},
        {'columns': ['event_control_id']},
        {'columns': ['document_id']},
        {'columns': ['control_issue_at'], 'type': 'brin'},
        {'columns': ['control_name']}
    ]
) }}

-- One row per control. An event is replaced as a whole when it is reloaded, as in stg_document_controls
select
    control_id,
    event_control_id,
    control_position,
    document_id,
    event_creation_document_id,
    document_receipt_at,
    document_channel_acquisition_id,
    acquisition_type,
    document_subtype,
    document_category,
    document_issuing_country,
    document_issue_year,
    control_applied_status,
    control_receipt_at,
    control_issue_at,
    control_score,
    control_status,
    document_face_id,
    document_type,
    control_domain,
    control_channel_acquisition_id,
    control_subject,
    control_name,
    {{ day_number('control_receipt_at') }} as control_receipt_day_number
from {{ ref('int_document_controls_enriched') }}
{% if is_incremental() %}
    -- same window as stg_document_controls
    where control_receipt_at >= (
        select
            coalesce(
                {{ days_before('max(loaded.control_receipt_at)', var('late_arrival_days', 3)) }},
                {{ days_before(current_day(), var('lookback_days', 730)) }}
            )
        from {{ this }} as loaded
    )
{% else %}
    where {{ lookback_filter('control_issue_at') }}
{% endif %}
