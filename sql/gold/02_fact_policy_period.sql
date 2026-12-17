-- Fact source: one row per Silver policy period, keyed to the Gold dimensions.
-- Contract version (SCD2): the version whose [effective_from, effective_to) contains
-- the period start. Versions of one contract never overlap, so the join matches exactly
-- one version per period; the guard query at the end proves it before the MERGE.

CREATE OR REPLACE TEMP VIEW gold_fact_src AS
WITH joined AS (
    SELECT
        p.contract_id,
        p.period_start_date,
        p.period_end_date,
        p.renewal_year * 100 + p.renewal_month AS renewal_month_key,
        c.contract_version_key,
        xxhash64(
            coalesce(p.vehicle_age_band, 'unknown'),
            coalesce(p.power_band, 'unknown'),
            coalesce(p.fuel_type, 'unknown'),
            coalesce(p.vehicle_value_band, 'unknown')
        ) AS vehicle_band_key,
        xxhash64(coalesce(p.age_band, 'unknown'), coalesce(p.experience_band, 'unknown')) AS driver_band_key,
        coalesce(a.area_key, -1) AS area_key,
        coalesce(ch.channel_key, -1) AS channel_key,
        coalesce(r.risk_type_key, -1) AS risk_type_key,
        p.annual_premium,
        p.claims_cost,
        p.claims_count,
        p.exposure_years,
        p.is_mature,
        CASE WHEN p.is_mature THEN 'mature' ELSE 'immature' END AS maturity,
        -- Disjoint outcome of the period (DD-010, DD-022).
        CASE
            WHEN p.lapsed_at_renewal THEN 'lapsed_at_renewal'
            WHEN p.lapse_before_period THEN 'lapse_before_period'
            WHEN p.lapse_in_period THEN 'lapsed_in_period'
            ELSE 'in_force_full_period'
        END AS lapse_outcome,
        CASE
            WHEN p.lapsed_at_renewal OR p.lapse_before_period THEN 'zero_exposure'
            ELSE 'at_risk'
        END AS exposure_group,
        -- Headline population: excludes both zero-exposure groups (metric_definitions.md).
        NOT p.lapsed_at_renewal AND NOT p.lapse_before_period AS in_headline,
        p.lapsed_at_renewal,
        p.lapse_in_period,
        p.lapse_before_period,
        p.is_new_business,
        p.period_seq,
        p.record_origin,
        p.batch_id
    FROM ${t_policy_period} AS p
    LEFT JOIN ${t_dim_contract} AS c
        ON
            p.contract_id = c.contract_id
            AND p.period_start_date >= c.effective_from
            AND p.period_start_date < c.effective_to
    LEFT JOIN ${t_dim_area} AS a ON p.area = a.area_name
    LEFT JOIN ${t_dim_channel} AS ch ON p.distribution_channel = ch.channel_name
    LEFT JOIN ${t_dim_risk_type} AS r ON p.risk_type = r.risk_type_name
)

SELECT
    joined.*,
    sha2(to_json(struct(joined.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM joined;

-- Guard (read by the runner before the MERGE): the SCD2 join must neither drop nor
-- multiply periods.
SELECT
    (SELECT count(*) FROM ${t_policy_period}) AS silver_rows,
    count(*) AS fact_rows,
    count(DISTINCT contract_id, period_start_date) AS fact_keys,
    count_if(contract_version_key IS NULL) AS missing_contract_version
FROM gold_fact_src;
