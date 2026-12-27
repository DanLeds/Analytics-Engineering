{{ config(severity='warn') }}

-- Source events absent from staging: they arrived later than the late_arrival_days window.
-- Recover them with: dbt build --full-refresh --select V_STG_DOCUMENTS_CONTROLLED+
select
    src.id as event_id,
    src.data_eventdate
from {{ source('CONTROLS', 'test_technique_ae_document_controlled') }} as src
where not exists (
    select 1
    from {{ ref('V_STG_DOCUMENTS_CONTROLLED') }} as stg
    where stg.event_id = src.id
)
