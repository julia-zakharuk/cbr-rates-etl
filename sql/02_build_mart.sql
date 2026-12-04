-- Full rebuild of the daily rates mart (the dataset is small).
-- Airflow runs this file as a single transaction.
TRUNCATE mart.daily_rates;

INSERT INTO mart.daily_rates (calendar_date, char_code, name, unit_rate, source_rate_date)
SELECT d::date, r.char_code, r.name, r.unit_rate, r.rate_date
FROM generate_series(
        (SELECT min(rate_date) FROM raw.cbr_rates),
        (SELECT max(rate_date) FROM raw.cbr_rates),
        interval '1 day'
     ) AS d
CROSS JOIN LATERAL (
    -- the latest known rate on or before the calendar day, one row per currency
    SELECT DISTINCT ON (char_code) char_code, name, unit_rate, rate_date
    FROM raw.cbr_rates
    WHERE rate_date <= d::date
    ORDER BY char_code, rate_date DESC
) AS r;
