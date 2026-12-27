-- What happens between two nightly runs, plus a snapshot taken yesterday
DO $$
DECLARE
    last_day DATE;
BEGIN
    SELECT max(event_date) INTO last_day FROM public.raw_document_controls;

    -- one event on the last loaded day, one arriving 3 days late
    INSERT INTO public.raw_document_controls
    SELECT
        'ci_new_' || d.days_late, src.document_id,
        src.controls,
        src.document_faces,
        src.applied_status,
        last_day - d.days_late, src.score_category, src.recorded_at - d.days_late * interval '1 day'
    FROM public.raw_document_controls AS src
    CROSS JOIN (VALUES (0), (3)) AS d (days_late)
    WHERE src.id = 'control_400_1';

    -- one event already loaded is corrected, status and timestamp included
    UPDATE public.raw_document_controls
    SET applied_status = 'CORRECTED', recorded_at = recorded_at + interval '1 minute'
    WHERE id = 'control_400_2';

    -- one event already loaded loses its second control, a KO
    UPDATE public.raw_document_controls
    SET controls = controls - 1
    WHERE id = 'control_1200_1';

    UPDATE analytics.fct_control_scores_history
    SET
        snapshot_date = snapshot_date - 1,
        snapshot_day_number = snapshot_day_number - 1,
        unique_key = unique_key || '_yesterday';
END $$;
