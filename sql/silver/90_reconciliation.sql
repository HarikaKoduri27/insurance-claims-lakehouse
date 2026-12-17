-- Bronze -> Silver reconciliation, recounted from the tables themselves.
-- Equation: bronze_rows_processed = silver_rows + superseded_versions + parse_error_rows

CREATE OR REPLACE TEMP VIEW recon_bronze AS
SELECT
    b.*,
    (
        b._rescued_data IS NULL
        AND b.id RLIKE '^[0-9]{1,18}$'
        AND b.date_last_renewal RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
        AND try_to_timestamp(b.date_last_renewal, 'dd/MM/yyyy') IS NOT NULL
    ) AS key_ok
FROM ${t_bronze_policy_period} AS b
LEFT SEMI JOIN ${t_batch_log} AS l ON b.batch_id = l.batch_id;

SELECT
    (SELECT count(*) FROM ${t_bronze_policy_period}) AS bronze_rows_total,
    (SELECT count(*) FROM recon_bronze) AS bronze_rows_processed,
    (SELECT count(*) FROM ${t_batch_log}) AS batches_processed,
    (
        SELECT count(*) FROM recon_bronze
        WHERE key_ok
    ) AS bronze_rows_valid_key,
    (
        SELECT count(DISTINCT id, date_last_renewal) FROM recon_bronze
        WHERE key_ok
    ) AS bronze_distinct_keys,
    (SELECT count(*) FROM ${t_policy_period}) AS silver_rows,
    (SELECT count(*) FROM ${t_parse_errors}) AS parse_error_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE size(parse_error_columns) > 0
    ) AS rows_with_parse_errors_retained,
    (
        SELECT count(*) FROM recon_bronze
        WHERE type_fuel = 'NA'
    ) AS bronze_fuel_na,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE fuel_type IS NULL
    ) AS silver_fuel_null,
    (
        SELECT count(*) FROM recon_bronze
        WHERE length = 'NA'
    ) AS bronze_length_na,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE length_m IS NULL
    ) AS silver_length_null,
    (
        SELECT count(*) FROM recon_bronze
        WHERE date_lapse = ''
    ) AS bronze_date_lapse_empty,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE contract_lapse_date IS NULL
    ) AS silver_lapse_date_null,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE power_missing
    ) AS power_missing_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE lapsed_at_renewal
    ) AS lapsed_at_renewal_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE lapse_in_period
    ) AS lapse_in_period_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE lapse_before_period
    ) AS lapse_before_period_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE is_mature
    ) AS mature_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE NOT is_mature
    ) AS immature_rows,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE NOT is_mature AND renewal_year <> 2018
    ) AS immature_rows_not_2018,
    (SELECT round(sum(exposure_years), 2) FROM ${t_policy_period}) AS exposure_years_total,
    (
        SELECT round(sum(exposure_years), 2) FROM ${t_policy_period}
        WHERE is_mature
    ) AS exposure_years_mature,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE exposure_years = 0
    ) AS zero_exposure_rows,
    (
        SELECT round(sum(exposure_years), 2) FROM ${t_policy_period}
        WHERE lapse_before_period
    ) AS exposure_years_lapse_before_period,
    (
        SELECT coalesce(sum(annual_premium), 0) FROM ${t_policy_period}
        WHERE lapse_before_period
    ) AS premium_lapse_before_period,
    (
        SELECT coalesce(sum(claims_cost), 0) FROM ${t_policy_period}
        WHERE lapse_before_period
    ) AS claims_cost_lapse_before_period,
    (SELECT coalesce(sum(annual_premium), 0) FROM ${t_policy_period}) AS premium_total,
    (SELECT coalesce(sum(claims_cost), 0) FROM ${t_policy_period}) AS claims_cost_total,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE gap_days_from_prior > 0
    ) AS continuity_gaps,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE gap_days_from_prior < 0
    ) AS continuity_overlaps,
    (SELECT count(DISTINCT contract_id) FROM ${t_policy_period}) AS silver_contracts,
    (SELECT count(*) FROM ${t_policyholder_dates}) AS restricted_date_rows,
    (SELECT count(*) FROM ${t_dim_contract}) AS dim_versions,
    (
        SELECT count(*) FROM ${t_dim_contract}
        WHERE is_current
    ) AS dim_current_versions,
    (SELECT count(DISTINCT contract_id) FROM ${t_dim_contract}) AS dim_contracts,
    (
        SELECT count(*) FROM ${t_dim_contract}
        WHERE change_reason = 'attribute_change'
    ) AS dim_attribute_changes,
    (
        SELECT count(*) FROM ${t_dim_contract}
        WHERE change_reason = 'continuity_gap'
    ) AS dim_continuity_gaps,
    (SELECT count(*) FROM ${t_bronze_claim_type_sample}) AS sample_bronze_rows,
    (SELECT count(*) FROM ${t_claim_type_sample}) AS sample_silver_rows,
    (SELECT coalesce(sum(source_row_count), 0) FROM ${t_claim_type_sample}) AS sample_source_rows_represented,
    (
        SELECT count(*)
        FROM ${t_claim_type_sample}
        WHERE
            contract_id IS NULL OR claims_cost_year IS NULL
            OR claims_cost_by_type IS NULL OR claim_type IS NULL
    ) AS sample_parse_failures,
    (SELECT count(*) FROM ${t_bronze_quarantine}) AS bronze_quarantine_rows;
