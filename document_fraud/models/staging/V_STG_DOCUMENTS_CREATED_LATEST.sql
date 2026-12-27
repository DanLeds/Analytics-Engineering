{{ config(materialized='view') }}

-- A document can be created several times: keep its most recent creation event
select distinct on (document_id)
    event_id,
    receipt_at,
    issue_at,
    document_id,
    channel_acquisition_id,
    acquisition_type,
    document_subtype,
    document_category,
    document_issuing_country,
    document_issue_year
from {{ ref('V_STG_DOCUMENTS_CREATED') }}
order by document_id, issue_at desc, receipt_at desc, event_id desc
