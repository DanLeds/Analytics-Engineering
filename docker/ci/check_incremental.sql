-- After the second build: every source control exactly once, corrections applied, every KO found, history kept
DO $$
DECLARE
    expected BIGINT;
    expected_ko BIGINT;
    staged BIGINT;
    detailed BIGINT;
    detailed_ko BIGINT;
    fresh BIGINT;
    corrected BIGINT;
    snapshots BIGINT;
BEGIN
    SELECT
        sum(jsonb_array_length(controls)),
        count(DISTINCT document_id) FILTER (WHERE controls @> '[{"status": "KO"}]')
    INTO expected, expected_ko
    FROM public.raw_document_controls;
    SELECT count(*) INTO staged FROM analytics.stg_document_controls;
    SELECT
        count(*),
        count(DISTINCT document_id) FILTER (WHERE control_status = 'KO'),
        count(*) FILTER (WHERE event_control_id LIKE 'ci_new_%'),
        count(*) FILTER (WHERE control_applied_status = 'CORRECTED')
    INTO detailed, detailed_ko, fresh, corrected
    FROM analytics.fct_document_controls;
    SELECT count(DISTINCT snapshot_date) INTO snapshots FROM analytics.fct_control_scores_history;

    IF staged <> expected OR detailed <> expected OR detailed_ko <> expected_ko
        OR fresh <> 2 OR corrected <> 1 OR snapshots <> 2 THEN
        RAISE EXCEPTION 'incremental load: source=%, staging=%, detailed=%, KO documents=%/%, new events=%/2, corrected=%/1, snapshots=%/2',
            expected, staged, detailed, detailed_ko, expected_ko, fresh, corrected, snapshots;
    END IF;
    RAISE NOTICE 'incremental load OK: % controls, % KO documents, % snapshots', expected, expected_ko, snapshots;
END $$;
