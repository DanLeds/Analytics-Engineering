-- Starts on the first day of a month so that monthly metrics cover full months
{{ date_series(
    first_day_of_month(days_before(current_day(), var('lookback_days', 730))),
    current_day()
) }}
