-- Gold reconciliation: fact vs Silver, star-join integrity, zero-exposure and maturity
-- treatment, suppression summary. One row of scalar checks.

SELECT
    (SELECT count(*) FROM ${t_policy_period}) AS silver_rows,
    (SELECT count(*) FROM ${t_fact_policy_period}) AS fact_rows,
    (SELECT count(DISTINCT contract_id, period_start_date) FROM ${t_fact_policy_period}) AS fact_keys,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE contract_version_key IS NULL
    ) AS fact_missing_contract_version,
    (
        SELECT count(*) FROM ${t_fact_policy_period} AS f
        LEFT ANTI JOIN ${t_dim_contract} AS c ON f.contract_version_key = c.contract_version_key
    ) AS fact_orphan_contract_version,
    (
        SELECT count(*) FROM ${t_fact_policy_period} AS f
        LEFT ANTI JOIN ${t_dim_vehicle_band} AS d ON f.vehicle_band_key = d.vehicle_band_key
    ) AS fact_orphan_vehicle_band,
    (
        SELECT count(*) FROM ${t_fact_policy_period} AS f
        LEFT ANTI JOIN ${t_dim_driver_band} AS d ON f.driver_band_key = d.driver_band_key
    ) AS fact_orphan_driver_band,
    (
        SELECT count(*) FROM ${t_fact_policy_period} AS f
        LEFT ANTI JOIN ${t_dim_renewal_month} AS d ON f.renewal_month_key = d.renewal_month_key
    ) AS fact_orphan_renewal_month,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE area_key = -1 OR channel_key = -1 OR risk_type_key = -1
    ) AS fact_unknown_code_rows,
    (SELECT sum(annual_premium) FROM ${t_policy_period}) AS silver_annual_premium,
    (SELECT sum(annual_premium) FROM ${t_fact_policy_period}) AS fact_annual_premium,
    (SELECT sum(claims_cost) FROM ${t_policy_period}) AS silver_claims_cost,
    (SELECT sum(claims_cost) FROM ${t_fact_policy_period}) AS fact_claims_cost,
    (SELECT sum(claims_count) FROM ${t_policy_period}) AS silver_claims_count,
    (SELECT sum(claims_count) FROM ${t_fact_policy_period}) AS fact_claims_count,
    (SELECT round(sum(exposure_years), 6) FROM ${t_policy_period}) AS silver_exposure_years,
    (SELECT round(sum(exposure_years), 6) FROM ${t_fact_policy_period}) AS fact_exposure_years,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE NOT in_headline
    ) AS fact_zero_exposure_rows,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE NOT in_headline AND exposure_years <> 0
    ) AS fact_zero_group_with_exposure,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE in_headline AND exposure_years = 0
    ) AS fact_headline_rows_with_zero_exposure,
    (
        SELECT count(*) FROM ${t_fact_policy_period} AS f
        INNER JOIN ${t_policy_period} AS p
            ON f.contract_id = p.contract_id AND f.period_start_date = p.period_start_date
        WHERE
            f.is_mature <> p.is_mature
            OR f.lapsed_at_renewal <> p.lapsed_at_renewal
            OR f.lapse_before_period <> p.lapse_before_period
            OR f.exposure_years <> p.exposure_years
    ) AS fact_flag_mismatches,
    (
        SELECT count(*) FROM ${t_dim_renewal_month}
        WHERE maturity = 'mixed'
    ) AS months_mixed_maturity,
    (
        SELECT count(*) FROM ${t_fact_policy_period}
        WHERE maturity = 'immature' AND renewal_month_key < 201801
    ) AS immature_rows_before_2018,
    (SELECT count(*) FROM ${t_dim_renewal_month}) AS dim_renewal_month_rows,
    (SELECT count(*) FROM ${t_dim_contract}) AS dim_contract_rows,
    (SELECT count(*) FROM ${t_silver_dim_contract}) AS silver_dim_contract_rows,
    (
        SELECT count(*) FROM ${t_dim_contract}
        WHERE is_current
    ) AS dim_contract_current_rows,
    (SELECT count(*) FROM ${t_dim_vehicle_band}) AS dim_vehicle_band_rows,
    (SELECT count(*) FROM ${t_dim_driver_band}) AS dim_driver_band_rows,
    (SELECT count(*) FROM ${t_dim_area}) AS dim_area_rows,
    (SELECT count(*) FROM ${t_dim_channel}) AS dim_channel_rows,
    (SELECT count(*) FROM ${t_dim_risk_type}) AS dim_risk_type_rows,
    (SELECT count(*) FROM ${t_mart_portfolio_monthly}) AS mart_portfolio_monthly_rows,
    (SELECT count(*) FROM ${t_mart_segment}) AS mart_segment_rows,
    (SELECT count(*) FROM ${t_mart_lapse_retention}) AS mart_lapse_retention_rows,
    (SELECT count(*) FROM ${t_mart_sensitivity}) AS mart_sensitivity_rows,
    (SELECT count(*) FROM ${t_mart_claim_type_sample}) AS mart_claim_type_sample_rows,
    (SELECT count(*) FROM ${t_api_segment_metrics}) AS api_segment_metrics_rows,
    (SELECT count(*) FROM gold_cells) AS cells,
    (
        SELECT count(*) FROM gold_cells
        WHERE suppression_reason = 'below_min_contracts'
    ) AS cells_suppressed_below_min,
    (
        SELECT count(*) FROM gold_cells
        WHERE suppression_reason = 'complementary'
    ) AS cells_suppressed_complementary,
    (SELECT coalesce(sum(source_row_count), 0) FROM ${t_claim_type_sample}) AS silver_sample_source_rows,
    (SELECT sum(claims_cost_by_type) FROM ${t_claim_type_sample}) AS silver_sample_claims_cost;
