-- Starts on the first day of a month so that monthly metrics cover full months
select spine.date_day::date as date_day
from generate_series(
    date_trunc('month', current_date - interval '{{ var("lookback_days", 730) }} days'),
    current_date,
    interval '1 day'
) as spine (date_day)
