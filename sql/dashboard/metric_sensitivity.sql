-- Dashboard dataset: the six population definitions for all and mature periods
-- (docs/metric_definitions.md#claims-ratio). Source: the published sensitivity mart.
SELECT
    period_scope,
    population,
    population_order,
    excludes,
    CASE WHEN suppressed THEN 'suppressed' ELSE 'published' END AS publication_status,
    periods,
    annual_premium,
    claims_cost,
    claims_count,
    claims_ratio,
    claim_frequency,
    claim_severity
FROM ${catalog}.gold.mart_sensitivity
