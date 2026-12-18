-- Dashboard dataset: mature vs immature headline figures side by side (docs/dashboard.md).
-- Source: the published monthly mart; every month is wholly mature or wholly immature.
-- Ratios follow docs/metric_definitions.md: claims ratio = cost / premium, frequency =
-- claims / exposure-years, severity = cost / claims. If any month in a group is suppressed,
-- the whole group is NULL, so a sum never silently omits a hidden month.
SELECT
    maturity,
    CASE
        WHEN maturity = 'mature' THEN 'Mature: renewals Nov 2015 to Dec 2017'
        ELSE 'IMMATURE: 2018 renewals, claims still developing'
    END AS period_label,
    count(*) AS renewal_months,
    CASE WHEN NOT bool_or(headline_suppressed) THEN sum(headline_periods) END AS policy_periods,
    CASE WHEN NOT bool_or(headline_suppressed) THEN sum(headline_annual_premium) END AS annual_premium,
    CASE WHEN NOT bool_or(headline_suppressed) THEN sum(headline_claims_cost) END AS claims_cost,
    CASE WHEN NOT bool_or(headline_suppressed) THEN sum(headline_claims_count) END AS claims_count,
    CASE
        WHEN NOT bool_or(headline_suppressed)
            THEN sum(headline_claims_cost) / nullif(sum(headline_annual_premium), 0)
    END AS claims_ratio,
    CASE
        WHEN NOT bool_or(headline_suppressed)
            THEN sum(headline_claims_count) / nullif(sum(headline_exposure_years), 0)
    END AS claim_frequency,
    CASE
        WHEN NOT bool_or(headline_suppressed)
            THEN sum(headline_claims_cost) / nullif(sum(headline_claims_count), 0)
    END AS claim_severity
FROM ${catalog}.gold.mart_portfolio_monthly
GROUP BY maturity
