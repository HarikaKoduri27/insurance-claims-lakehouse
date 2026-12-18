-- Dashboard dataset: one row per segment value and maturity (docs/dashboard.md).
-- Source: the published segment mart (risk type, area, channel, age band); no other
-- dimensions exist in Gold. Values as published: NULL if suppressed, never 0.
-- retention_rate uses the definition of gold.mart_lapse_retention (periods in force /
-- periods offered = headline periods / all periods), from two values of the same row,
-- and is NULL whenever either group in the row is suppressed.
SELECT
    segment_type,
    segment_value,
    maturity,
    CASE
        WHEN headline_suppressed OR zero_exposure_suppressed THEN 'suppressed'
        ELSE 'published'
    END AS publication_status,
    headline_contracts,
    headline_periods,
    headline_annual_premium,
    headline_claims_cost,
    headline_claims_ratio,
    headline_claim_frequency,
    headline_claim_severity,
    all_periods AS periods_offered,
    CASE
        WHEN NOT (headline_suppressed OR zero_exposure_suppressed)
            THEN headline_periods / nullif(all_periods, 0)
    END AS retention_rate
FROM ${catalog}.gold.mart_segment
