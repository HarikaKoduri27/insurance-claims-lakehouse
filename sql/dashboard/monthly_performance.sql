-- Dashboard dataset: one row per renewal month, Headline population (docs/dashboard.md).
-- Source: the published monthly mart, values as published (NULL if suppressed, never 0).
-- renewal_month_start is the first day of the renewal month, used only as a chart axis.
SELECT
    make_date(renewal_year, renewal_month, 1) AS renewal_month_start,
    maturity,
    CASE WHEN headline_suppressed THEN 'suppressed' ELSE 'published' END AS headline_status,
    headline_periods,
    headline_annual_premium,
    headline_claims_cost,
    headline_claims_count,
    headline_claims_ratio,
    headline_claim_frequency,
    headline_claim_severity
FROM ${catalog}.gold.mart_portfolio_monthly
