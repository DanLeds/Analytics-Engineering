{{ config(severity='warn') }}

-- Source events absent from staging: they arrived later than the late_arrival_days window.
-- Recover them with: dbt build --full-refresh --select stg_document_controls+
select
    src.id as event_id,
    src.event_date
from {{ source('CONTROLS', 'raw_document_controls') }} as src
where not exists (
    select 1
    from {{ ref('stg_document_controls') }} as stg
    where stg.event_id = src.id
)
