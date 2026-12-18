-- Dashboard dataset: lapse and retention by renewal month (docs/dashboard.md).
-- Source: the published lapse/retention mart, values as published.
-- retention_rate = periods in force / periods offered (in force = not lapsed at or before
-- the period start). in_period_lapse_rate = periods lapsed during the period / periods in
-- force; NULL where the split is suppressed (groups under 10 contracts or complements).
SELECT
    make_date(renewal_year, renewal_month, 1) AS renewal_month_start,
    maturity,
    periods_offered,
    periods_in_force,
    periods_not_in_force,
    retention_rate,
    in_period_lapse_rate,
    CASE WHEN lapse_split_suppressed THEN 'suppressed' ELSE 'published' END AS lapse_split_status
FROM ${catalog}.gold.mart_lapse_retention
