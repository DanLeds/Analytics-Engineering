-- After the second build: every source event exactly once, corrections applied, history kept
DO $$
DECLARE
    expected BIGINT;
    staged BIGINT;
    detailed BIGINT;
    fresh BIGINT;
    corrected BIGINT;
    snapshots BIGINT;
BEGIN
    SELECT count(*) INTO expected FROM public.test_technique_ae_document_controlled;
    SELECT count(*) INTO staged FROM analytics.stg_document_controls;
    SELECT
        count(*),
        count(*) FILTER (WHERE event_control_id LIKE 'ci_new_%'),
        count(*) FILTER (WHERE control_applied_status = 'CORRECTED')
    INTO detailed, fresh, corrected
    FROM analytics.fct_document_controls;
    SELECT count(DISTINCT snapshot_date) INTO snapshots FROM analytics.fct_control_scores_history;

    IF staged <> expected OR detailed <> expected OR fresh <> 2 OR corrected <> 1 OR snapshots <> 2 THEN
        RAISE EXCEPTION 'incremental load: source=%, staging=%, detailed=%, new events=%/2, corrected=%/1, snapshots=%/2',
            expected, staged, detailed, fresh, corrected, snapshots;
    END IF;
    RAISE NOTICE 'incremental load OK: % events, % snapshots', expected, snapshots;
END $$;
