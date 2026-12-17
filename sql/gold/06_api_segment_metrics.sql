-- API-ready view contract (docs/gold.md#api-ready-view). One row per published group:
-- renewal month or segment value, by maturity. Built only from the suppressed marts, so
-- it adds no number that is not already published there and cannot undo suppression.
-- On Databricks this SELECT is the body of a view; locally it is materialized.

CREATE OR REPLACE TEMP VIEW gold_api_segment_metrics_src AS
WITH unioned AS (
    SELECT
        'renewal_month' AS dimension_type,
        concat(cast(renewal_year AS STRING), '-', lpad(cast(renewal_month AS STRING), 2, '0')) AS dimension_value,
        maturity,
        headline_suppressed,
        headline_contracts,
        headline_periods,
        headline_annual_premium,
        headline_claims_cost,
        headline_claims_count,
        headline_exposure_years,
        headline_claims_ratio,
        headline_claim_frequency,
        headline_claim_severity,
        zero_exposure_suppressed,
        zero_exposure_periods,
        zero_exposure_annual_premium,
        zero_exposure_claims_cost,
        all_claims_ratio
    FROM ${t_mart_portfolio_monthly}
    UNION ALL
    SELECT
        segment_type AS dimension_type,
        segment_value AS dimension_value,
        maturity,
        headline_suppressed,
        headline_contracts,
        headline_periods,
        headline_annual_premium,
        headline_claims_cost,
        headline_claims_count,
        headline_exposure_years,
        headline_claims_ratio,
        headline_claim_frequency,
        headline_claim_severity,
        zero_exposure_suppressed,
        zero_exposure_periods,
        zero_exposure_annual_premium,
        zero_exposure_claims_cost,
        all_claims_ratio
    FROM ${t_mart_segment}
),

base AS (
    SELECT
        u.dimension_type,
        u.dimension_value,
        u.maturity,
        'EUR' AS currency,
        'annual premium after taxes incl. internal and external expenses; not earned premium'
            AS premium_basis,
        'excludes lapsed_at_renewal and lapse_before_period (zero exposure)' AS headline_population,
        u.headline_suppressed OR u.zero_exposure_suppressed AS suppressed,
        u.headline_suppressed,
        u.headline_contracts,
        u.headline_periods,
        u.headline_annual_premium,
        u.headline_claims_cost,
        u.headline_claims_count,
        u.headline_exposure_years,
        u.headline_claims_ratio,
        u.headline_claim_frequency,
        u.headline_claim_severity,
        u.zero_exposure_suppressed,
        u.zero_exposure_periods,
        u.zero_exposure_annual_premium,
        u.zero_exposure_claims_cost,
        u.all_claims_ratio
    FROM unioned AS u
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

MERGE INTO ${t_api_segment_metrics} AS t
USING gold_api_segment_metrics_src AS s
    ON
        t.dimension_type = s.dimension_type
        AND t.dimension_value = s.dimension_value
        AND t.maturity = s.maturity
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
