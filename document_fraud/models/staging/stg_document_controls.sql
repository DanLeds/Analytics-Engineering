{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_id',
    on_schema_change='sync_all_columns',
    indexes=[
        {'columns': ['control_id']},
        {'columns': ['event_id']},
        {'columns': ['document_id']},
        {'columns': ['control_name']},
        {'columns': ['receipt_at']},
    ]
) }}

-- One row per control. An event lists one or more controls, and is replaced as a whole when it is
-- reloaded, so a control removed by a correction does not stay behind.
with base as (
    select
        dc.id as event_id,
        coalesce(items.control_position, 0) as control_position,
        dc.applied_status as control_applied_status,
        dc.event_date as receipt_at,
        dc.document_id,
        dc.score_category as control_score,
        dc.recorded_at as issue_at,
        items.control ->> 'status' as control_status,
        items.control ->> 'scores' as control_scores,
        dc.document_faces #>> '{0, id}' as document_face_id,
        dc.document_faces #>> '{0, type}' as document_type,
        dc.document_faces #>> '{0, domain}' as control_domain,
        dc.document_faces #>> '{0, channel_id}' as channel_acquisition_id,
        lower(trim(items.control ->> 'identifier')) as control_identifier
    from {{ source('CONTROLS', 'raw_document_controls') }} as dc
    -- left join: an event without any control is kept
    left join
        lateral jsonb_array_elements(
            case when jsonb_typeof(dc.controls) = 'array' then dc.controls end
        ) with ordinality as items (control, control_position)
        on true
    where
        1 = 1
        {% if is_incremental() %}
        -- reload the last days already loaded: late events are added, corrected events are updated
            and dc.event_date >= (
                select coalesce(max(loaded.receipt_at) - {{ var('late_arrival_days', 3) }}, '-infinity'::date)
                from {{ this }} as loaded
            )
        {% endif %}
)

select
    event_id || '_' || control_position as control_id,
    event_id,
    control_position,
    control_applied_status,
    receipt_at,
    document_id,
    control_score,
    issue_at,
    control_status,
    control_scores,
    document_face_id,
    document_type,
    control_domain,
    channel_acquisition_id,
    control_identifier,
    case
        when position('document' in control_identifier) > 0 then 'document'
        when position('applicant' in control_identifier) > 0 then 'applicant'
    end as control_subject,
    case
        when position('alternatefamilynameconsistency' in control_identifier) > 0 then 'alternate_family_name_consistency'
        when position('alternatefamilynamedetection' in control_identifier) > 0 then 'alternate_family_name_detection'
        when position('familynameaccountholdersearch' in control_identifier) > 0 then 'family_name_account_holder_search'
        when position('familynameconsistency' in control_identifier) > 0 then 'family_name_consistency'
        when position('familynamesearch' in control_identifier) > 0 then 'family_name_search'
        when position('addresslocalityconsistency' in control_identifier) > 0 then 'address_locality_consistency'
        when position('addressconsistency' in control_identifier) > 0 then 'address_consistency'
        when position('birthdatemrzconsistency' in control_identifier) > 0 then 'birthdate_mrz_consistency'
        when position('personalidconsistency' in control_identifier) > 0 then 'personal_id_consistency'
        when position('bicibanconsistency' in control_identifier) > 0 then 'bic_iban_consistency'
        when position('datevalidation' in control_identifier) > 0 then 'date_validation'
    end as control_name
from base
