-- One row per control, with the attributes of the document it applies to
select
    controls.control_id,
    controls.event_id as event_control_id,
    controls.control_position,
    controls.document_id,
    controls.control_applied_status,
    controls.receipt_at as control_receipt_at,
    controls.issue_at as control_issue_at,
    controls.control_score,
    controls.control_status,
    controls.document_face_id,
    controls.document_type,
    controls.control_domain,
    controls.channel_acquisition_id as control_channel_acquisition_id,
    controls.control_subject,
    controls.control_name,
    creations.event_id as event_creation_document_id,
    creations.receipt_at as document_receipt_at,
    creations.channel_acquisition_id as document_channel_acquisition_id,
    creations.acquisition_type,
    creations.document_subtype,
    creations.document_category,
    creations.document_issuing_country,
    creations.document_issue_year
from {{ ref('stg_document_controls') }} as controls
left join {{ ref('int_document_creations_latest') }} as creations
    on controls.document_id = creations.document_id
