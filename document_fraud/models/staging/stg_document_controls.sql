{{ config(
    materialized='incremental',
    incremental_strategy=replace_strategy(),
    partition_by=partition_by_day_number('receipt_day_number'),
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
        coalesce(items.item_position, 0) as control_position,
        dc.applied_status as control_applied_status,
        dc.event_date as receipt_at,
        dc.document_id,
        dc.score_category as control_score,
        dc.recorded_at as issue_at,
        {{ json_text('items.item', 'status') }} as control_status,
        {{ json_text('items.item', 'scores') }} as control_scores,
        {{ json_text('dc.document_faces', 'id', index=0) }} as document_face_id,
        {{ json_text('dc.document_faces', 'type', index=0) }} as document_type,
        {{ json_text('dc.document_faces', 'domain', index=0) }} as control_domain,
        {{ json_text('dc.document_faces', 'channel_id', index=0) }} as channel_acquisition_id,
        lower(trim({{ json_text('items.item', 'identifier') }})) as control_identifier
    from {{ source('CONTROLS', 'raw_document_controls') }} as dc
    -- left join: an event without any control is kept
    {{ left_join_json_array('dc.controls', 'items') }}
    where
        1 = 1
        {% if is_incremental() %}
        -- reload the last days already loaded: late events are added, corrected events are updated
            and dc.event_date >= (
                select coalesce({{ days_before('max(loaded.receipt_at)', var('late_arrival_days', 3)) }}, cast('0001-01-01' as date))
                from {{ this }} as loaded
            )
        {% endif %}
)

select
    event_id || '_' || cast(control_position as {{ dbt.type_string() }}) as control_id,
    event_id,
    control_position,
    control_applied_status,
    receipt_at,
    {{ day_number('receipt_at') }} as receipt_day_number,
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
        when control_identifier like '%document%' then 'document'
        when control_identifier like '%applicant%' then 'applicant'
    end as control_subject,
    case
        when control_identifier like '%alternatefamilynameconsistency%' then 'alternate_family_name_consistency'
        when control_identifier like '%alternatefamilynamedetection%' then 'alternate_family_name_detection'
        when control_identifier like '%familynameaccountholdersearch%' then 'family_name_account_holder_search'
        when control_identifier like '%familynameconsistency%' then 'family_name_consistency'
        when control_identifier like '%familynamesearch%' then 'family_name_search'
        when control_identifier like '%addresslocalityconsistency%' then 'address_locality_consistency'
        when control_identifier like '%addressconsistency%' then 'address_consistency'
        when control_identifier like '%birthdatemrzconsistency%' then 'birthdate_mrz_consistency'
        when control_identifier like '%personalidconsistency%' then 'personal_id_consistency'
        when control_identifier like '%bicibanconsistency%' then 'bic_iban_consistency'
        when control_identifier like '%datevalidation%' then 'date_validation'
    end as control_name
from base
