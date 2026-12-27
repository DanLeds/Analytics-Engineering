-- What happens between two nightly runs, plus a snapshot taken yesterday
DO $$
DECLARE
    last_day DATE;
BEGIN
    SELECT max(data_eventdate) INTO last_day FROM public.test_technique_ae_document_controlled;

    -- one event on the last loaded day, one arriving 3 days late
    INSERT INTO public.test_technique_ae_document_controlled
    SELECT
        'ci_new_' || d.days_late, src.doc_id,
        src.data_documentcontrolsdata_documentcontrols_anonymized,
        src.data_documentcontrolsdata_documentfaceids,
        src.data_documentcontrolsdata_status,
        last_day - d.days_late, src.data_score, src.time - d.days_late * interval '1 day'
    FROM public.test_technique_ae_document_controlled AS src
    CROSS JOIN (VALUES (0), (3)) AS d (days_late)
    WHERE src.id = 'control_400_1';

    -- one event already loaded is corrected, status and timestamp included
    UPDATE public.test_technique_ae_document_controlled
    SET data_documentcontrolsdata_status = 'CORRECTED', time = time + interval '1 minute'
    WHERE id = 'control_400_2';

    UPDATE analytics."RESULTS_CONTROL_SCORE_HISTORY"
    SET snapshot_date = snapshot_date - 1, unique_key = unique_key || '_yesterday';
END $$;
