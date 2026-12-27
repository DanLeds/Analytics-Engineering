-- Events received between two runs, dated on the last day already loaded
INSERT INTO public.test_technique_ae_document_controlled
SELECT
    'ci_new_' || row_number() OVER (ORDER BY id),
    doc_id,
    data_documentcontrolsdata_documentcontrols_anonymized,
    data_documentcontrolsdata_documentfaceids,
    data_documentcontrolsdata_status,
    data_eventdate,
    data_score,
    time
FROM public.test_technique_ae_document_controlled
WHERE data_eventdate = (SELECT max(data_eventdate) FROM public.test_technique_ae_document_controlled)
ORDER BY id
LIMIT 2;
