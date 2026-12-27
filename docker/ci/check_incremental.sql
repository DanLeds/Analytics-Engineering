-- After the second build, both incremental models must hold every source event exactly once
DO $$
DECLARE
    expected BIGINT;
    staged BIGINT;
    detailed BIGINT;
    fresh BIGINT;
BEGIN
    SELECT count(*) INTO expected FROM public.test_technique_ae_document_controlled;
    SELECT count(*) INTO staged FROM analytics."V_STG_DOCUMENTS_CONTROLLED";
    SELECT count(*), count(*) FILTER (WHERE event_control_id LIKE 'ci_new_%')
    INTO detailed, fresh
    FROM analytics."DOCUMENTS_CONTROLED_DETAILED";

    IF staged <> expected OR detailed <> expected OR fresh <> 2 THEN
        RAISE EXCEPTION 'incremental load: source=%, staging=%, detailed=%, new events=%/2', expected, staged, detailed, fresh;
    END IF;
    RAISE NOTICE 'incremental load OK: % events', expected;
END $$;
