{{ config(materialized='view') }}

with document_subtype_treatment as (
    select
        dc.id as event_id,
        dc.event_date as receipt_at,
        dc.recorded_at as issue_at,
        dc.document_id,
        dc.channel_id as channel_acquisition_id,
        lower(trim(dc.acquisition_type)) as acquisition_type,
        lower(trim(dc.document_subtype)) as document_subtype,
        dc.document_type as document_category,
        case
            when
                dc.document_subtype like '%ADDRESS_PROOF%'
                or dc.document_subtype like '%BANK_ACCOUNT_DETAILS%'
                or dc.document_subtype like '%BANK_ACCOUNT_STATEMENT%'
                or dc.document_subtype like '%INCOME_TAX_DECLARATION_STATEMENT%'
                or dc.document_subtype like '%INCOME_TAX_STATEMENT%'
                or dc.document_subtype like '%PAYSLIP%'
                or dc.document_subtype like '%VEHICLE_INSURANCE_INFORMATION_STATEMENT%'
                or dc.document_subtype like '%VEHICLE_REGISTRATION_CERTIFICATE%'
                then right(dc.document_subtype, 3)
            when
                dc.document_subtype like '%DRIVING_LICENSE%'
                and dc.document_subtype like '%CARD%'
                then left(right(dc.document_subtype, 13), 3)
            when
                dc.document_subtype like '%DRIVING_LICENSE%'
                and dc.document_subtype like '%PAPER%'
                then left(right(dc.document_subtype, 14), 3)
            when
                dc.document_subtype like '%DRIVING_LICENSE_%'
                and dc.document_subtype not like '%XYZ%'
                then left(right(dc.document_subtype, 8), 3)
            when dc.document_subtype like '%XYZ%'
                then 'XYZ'
            when dc.document_subtype like '%ID_CARD%'
                then left(right(dc.document_subtype, 8), 3)
            when
                dc.document_subtype like '%PASSPORT%'
                and dc.document_subtype not like '%XYZ%'
                then left(right(dc.document_subtype, 8), 3)
            when
                dc.document_subtype like '%RESIDENCE_PERMIT%'
                and dc.document_subtype not like '%XYZ%'
                then left(right(dc.document_subtype, 8), 3)
        end as document_issuing_country,
        case
            when (
                dc.document_subtype like '%RESIDENCE_PERMIT%'
                or dc.document_subtype like '%PASSPORT%'
                or dc.document_subtype like '%ID_CARD%'
                or dc.document_subtype like '%DRIVING_LICENSE%'
            )
            and dc.document_subtype not like '%XYZ%'
                then right(dc.document_subtype, 4)
        end as document_issue_year
    from {{ source('CREATION', 'raw_document_creations') }} as dc
)

select
    event_id,
    receipt_at,
    issue_at,
    document_id,
    channel_acquisition_id,
    acquisition_type,
    document_subtype,
    lower(trim(document_category)) as document_category,
    lower(trim(document_issuing_country)) as document_issuing_country,
    lower(trim(document_issue_year)) as document_issue_year
from document_subtype_treatment
