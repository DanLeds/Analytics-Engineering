{{ config(materialized='view') }}

-- A document can be created several times: keep its most recent creation event
with ranked as (
    select
        event_id,
        receipt_at,
        issue_at,
        document_id,
        channel_acquisition_id,
        acquisition_type,
        document_subtype,
        document_category,
        document_issuing_country,
        document_issue_year,
        row_number() over (
            partition by document_id
            order by issue_at desc, receipt_at desc, event_id desc
        ) as recency
    from {{ ref('stg_document_creations') }}
)

select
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
from ranked
where recency = 1
