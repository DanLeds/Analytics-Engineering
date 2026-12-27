-- Synthetic source data: no real person, document or client.
-- Deterministic (no random()), with dates relative to the day the container is created.

CREATE TABLE public.raw_document_creations (
    id VARCHAR(255) PRIMARY KEY,
    document_id VARCHAR(255) NOT NULL,
    channel_id VARCHAR(100),
    acquisition_type VARCHAR(50),
    document_subtype VARCHAR(255),
    document_type VARCHAR(100),
    event_date DATE NOT NULL,
    recorded_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE public.raw_document_controls (
    id VARCHAR(255) PRIMARY KEY,
    document_id VARCHAR(255) NOT NULL,
    controls JSONB,
    document_faces JSONB,
    applied_status VARCHAR(50),
    event_date DATE NOT NULL,
    score_category VARCHAR(50),
    recorded_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- 2,000 documents created over the last 400 days
INSERT INTO public.raw_document_creations
SELECT
    'created_' || n,
    'doc_' || n,
    CASE WHEN n % 3 = 0 THEN 'client 2' ELSE 'client 1' END,
    CASE WHEN n % 4 = 0 THEN 'PHONE_SCAN' ELSE 'FILE_UPLOAD' END,
    t.subtype,
    t.category,
    created_at::date,
    created_at
FROM generate_series(1, 2000) AS n
CROSS JOIN LATERAL (
    SELECT (current_date - n % 400)::timestamp + n % 480 * interval '1 minute' AS created_at
) AS d
INNER JOIN (
    VALUES
        (0, 'ID_CARD_FRA_2021', 'ID_CARD'),
        (1, 'PASSPORT_ESP_2019', 'PASSPORT'),
        (2, 'RESIDENCE_PERMIT_FRA_2020', 'RESIDENCE_PERMIT'),
        (3, 'DRIVING_LICENSE_FRA_CARD_2013', 'DRIVING_LICENSE'),
        (4, 'DRIVING_LICENSE_ITA_PAPER_1999', 'DRIVING_LICENSE'),
        (5, 'PAYSLIP_FRA', 'PAYSLIP'),
        (6, 'ADDRESS_PROOF_FRA', 'ADDRESS_PROOF'),
        (7, 'BANK_ACCOUNT_DETAILS_FRA', 'BANK_ACCOUNT_DETAILS'),
        (8, 'INCOME_TAX_STATEMENT_FRA', 'TAX_DOCUMENT'),
        (9, 'PASSPORT_XYZ', 'PASSPORT')
) AS t (idx, subtype, category)
    ON t.idx = n % 10;

-- 1 document in 50 is created a second time, five minutes later
INSERT INTO public.raw_document_creations
SELECT
    id || '_again',
    document_id,
    channel_id,
    acquisition_type,
    document_subtype,
    document_type,
    event_date,
    recorded_at + interval '5 minutes'
FROM public.raw_document_creations
WHERE substr(id, 9)::int % 50 = 0;

-- 3 control events per document. An event lists one control, or two for 1 document in 30:
-- half of these second controls are KO.
-- About 1 control in 16 is KO; 'client 3' never appears in the creation events, on purpose.
INSERT INTO public.raw_document_controls
SELECT
    'control_' || n || '_' || k,
    'doc_' || n,
    jsonb_build_array(jsonb_build_object(
        'identifier', c.identifier,
        'status', CASE
            WHEN (n * 7 + k * 5) % 16 = 0 THEN 'KO'
            WHEN (n + k) % 23 = 0 THEN 'NA'
            WHEN (n + k) % 41 = 0 THEN NULL
            ELSE 'OK'
        END,
        'scores', 'score_' || k
    )) || CASE
        WHEN n % 30 = 0 AND k = 1 THEN jsonb_build_array(jsonb_build_object(
            'identifier', 'applicant.familyNameSearch',
            'status', CASE WHEN n % 60 = 0 THEN 'KO' ELSE 'OK' END,
            'scores', 'score_second'
        ))
        ELSE '[]'::jsonb
    END,
    jsonb_build_array(jsonb_build_object(
        'id', 'face_' || n || '_' || k,
        'type', CASE WHEN k % 2 = 0 THEN 'VERSO' ELSE 'RECTO' END,
        'domain', 'kyc',
        'channel_id', CASE
            WHEN n % 97 = 0 THEN NULL
            WHEN n % 40 = 0 THEN 'client 3'
            WHEN n % 3 = 0 THEN 'client 2'
            ELSE 'client 1'
        END
    )),
    'DONE',
    d.controlled_at::date,
    CASE n % 5 WHEN 0 THEN 'advanced' WHEN 1 THEN 'enhanced' WHEN 2 THEN NULL ELSE 'standard' END,
    d.controlled_at
FROM generate_series(1, 2000) AS n
CROSS JOIN generate_series(1, 3) AS k
CROSS JOIN LATERAL (
    SELECT (current_date - n % 400)::timestamp + (n % 480 + k) * interval '1 minute' AS controlled_at
) AS d
INNER JOIN (
    VALUES
        (0, 'document.addressConsistency'),
        (1, 'document.addressLocalityConsistency'),
        (2, 'applicant.alternateFamilyNameConsistency'),
        (3, 'applicant.alternateFamilyNameDetection'),
        (4, 'document.bicIbanConsistency'),
        (5, 'document.birthdateMrzConsistency'),
        (6, 'document.dateValidation'),
        (7, 'applicant.familyNameAccountHolderSearch'),
        (8, 'applicant.familyNameConsistency'),
        (9, 'applicant.familyNameSearch'),
        (10, 'document.personalIdConsistency')
) AS c (idx, identifier)
    ON c.idx = (n + k * 4) % 11;
