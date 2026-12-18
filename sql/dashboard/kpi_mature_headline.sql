-- Dashboard dataset: headline KPIs, mature periods only (docs/dashboard.md).
-- Source: the published sensitivity mart. Population headline_excl_both = Mature ∩ Headline
-- (zero-exposure periods excluded), so immature 2018 renewals never enter these figures.
-- A suppressed row returns nothing rather than a partial or zero value.
SELECT
    periods AS policy_periods,
    annual_premium,
    claims_cost,
    claims_count,
    exposure_years,
    claims_ratio,
    claim_frequency,
    claim_severity
FROM ${catalog}.gold.mart_sensitivity
WHERE
    period_scope = 'mature'
    AND population = 'headline_excl_both'
    AND NOT suppressed
