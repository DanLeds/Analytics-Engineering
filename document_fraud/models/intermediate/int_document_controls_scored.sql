-- One row per control, with the status of its document within the control score
with controls as (
    select
        control_id,
        event_control_id,
        control_position,
        document_id,
        control_name,
        control_status,
        control_issue_at,
        control_channel_acquisition_id,
        document_category,
        document_issuing_country,
        coalesce(control_score, 'controlna') as control_score
    from {{ ref('int_document_controls_enriched') }}
    where {{ lookback_filter('control_issue_at') }}
)

select
    control_id,
    event_control_id,
    document_id,
    control_name,
    control_issue_at,
    control_channel_acquisition_id,
    document_category,
    document_issuing_country,
    control_score,
    {{ document_status('document_id, control_score') }} as document_status
from controls
