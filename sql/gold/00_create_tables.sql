-- Gold tables (Delta). Placeholders ${t_*} are table identifiers: a Unity Catalog name
-- on Databricks, delta.`<path>` locally. Re-running this file changes nothing.
-- Privacy: no exact birth or licence date and no whole-year age is stored in Gold.
-- Money is in euros. annual_premium is the premium after taxes incl. internal and
-- external expenses: it is NOT earned premium.

-- ---------------------------------------------------------------- dimensions

CREATE TABLE IF NOT EXISTS ${t_dim_renewal_month} (
    renewal_month_key INT NOT NULL,
    renewal_year INT,
    renewal_month INT,
    renewal_quarter INT,
    month_start_date DATE,
    month_end_date DATE,
    maturity STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_contract} (
    contract_version_key BIGINT NOT NULL,
    contract_id BIGINT NOT NULL,
    version_number INT,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN,
    change_reason STRING,
    periods_in_version INT,
    gap_days_before INT,
    annual_premium DECIMAL(12, 2),
    policies_in_force INT,
    lapse_count INT,
    distribution_channel STRING,
    risk_type STRING,
    area STRING,
    has_second_driver BOOLEAN,
    record_origin STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_vehicle_band} (
    vehicle_band_key BIGINT NOT NULL,
    vehicle_age_band STRING,
    power_band STRING,
    fuel_type STRING,
    vehicle_value_band STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_driver_band} (
    driver_band_key BIGINT NOT NULL,
    age_band STRING,
    experience_band STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_area} (
    area_key INT NOT NULL,
    area_name STRING,
    area_description STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_channel} (
    channel_key INT NOT NULL,
    channel_name STRING,
    channel_description STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_dim_risk_type} (
    risk_type_key INT NOT NULL,
    risk_type_name STRING,
    risk_type_description STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

-- ---------------------------------------------------------------- fact

-- One row per contract policy period (same grain and key as silver.policy_period).
-- Row-level and internal: published numbers come only from the suppressed marts.
CREATE TABLE IF NOT EXISTS ${t_fact_policy_period} (
    contract_id BIGINT NOT NULL,
    period_start_date DATE NOT NULL,
    period_end_date DATE,
    renewal_month_key INT,
    contract_version_key BIGINT,
    vehicle_band_key BIGINT,
    driver_band_key BIGINT,
    area_key INT,
    channel_key INT,
    risk_type_key INT,
    annual_premium DECIMAL(12, 2),
    claims_cost DECIMAL(14, 2),
    claims_count INT,
    exposure_years DOUBLE,
    is_mature BOOLEAN,
    maturity STRING,
    lapse_outcome STRING,
    exposure_group STRING,
    in_headline BOOLEAN,
    lapsed_at_renewal BOOLEAN,
    lapse_in_period BOOLEAN,
    lapse_before_period BOOLEAN,
    is_new_business BOOLEAN,
    period_seq INT,
    record_origin STRING,
    batch_id STRING,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

-- ---------------------------------------------------------------- marts (suppressed)
-- In every mart a group with fewer than ${min_contracts} contracts is suppressed, plus the
-- complementary cells needed so that it cannot be recovered by subtraction. Suppressed
-- values are stored as NULL; the raw values never reach a mart.

CREATE TABLE IF NOT EXISTS ${t_mart_portfolio_monthly} (
    renewal_month_key INT NOT NULL,
    renewal_year INT,
    renewal_month INT,
    maturity STRING,
    headline_suppressed BOOLEAN,
    headline_suppression_reason STRING,
    headline_contracts BIGINT,
    headline_periods BIGINT,
    headline_annual_premium DECIMAL(18, 2),
    headline_claims_cost DECIMAL(18, 2),
    headline_claims_count BIGINT,
    headline_exposure_years DOUBLE,
    headline_claims_ratio DOUBLE,
    headline_claim_frequency DOUBLE,
    headline_claim_severity DOUBLE,
    headline_pure_premium DOUBLE,
    zero_exposure_suppressed BOOLEAN,
    zero_exposure_suppression_reason STRING,
    zero_exposure_contracts BIGINT,
    zero_exposure_periods BIGINT,
    zero_exposure_annual_premium DECIMAL(18, 2),
    zero_exposure_claims_cost DECIMAL(18, 2),
    zero_exposure_claims_count BIGINT,
    all_periods BIGINT,
    all_annual_premium DECIMAL(18, 2),
    all_claims_cost DECIMAL(18, 2),
    all_claims_count BIGINT,
    all_claims_ratio DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_mart_segment} (
    segment_type STRING NOT NULL,
    segment_value STRING NOT NULL,
    maturity STRING NOT NULL,
    headline_suppressed BOOLEAN,
    headline_suppression_reason STRING,
    headline_contracts BIGINT,
    headline_periods BIGINT,
    headline_annual_premium DECIMAL(18, 2),
    headline_claims_cost DECIMAL(18, 2),
    headline_claims_count BIGINT,
    headline_exposure_years DOUBLE,
    headline_claims_ratio DOUBLE,
    headline_claim_frequency DOUBLE,
    headline_claim_severity DOUBLE,
    headline_pure_premium DOUBLE,
    zero_exposure_suppressed BOOLEAN,
    zero_exposure_suppression_reason STRING,
    zero_exposure_contracts BIGINT,
    zero_exposure_periods BIGINT,
    zero_exposure_annual_premium DECIMAL(18, 2),
    zero_exposure_claims_cost DECIMAL(18, 2),
    zero_exposure_claims_count BIGINT,
    all_periods BIGINT,
    all_annual_premium DECIMAL(18, 2),
    all_claims_cost DECIMAL(18, 2),
    all_claims_count BIGINT,
    all_claims_ratio DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_mart_lapse_retention} (
    renewal_month_key INT NOT NULL,
    renewal_year INT,
    renewal_month INT,
    maturity STRING,
    periods_offered BIGINT,
    periods_not_in_force BIGINT,
    annual_premium_not_in_force DECIMAL(18, 2),
    periods_in_force BIGINT,
    retention_rate DOUBLE,
    lapse_split_suppressed BOOLEAN,
    lapse_split_suppression_reason STRING,
    contracts_lapsed_in_period BIGINT,
    periods_lapsed_in_period BIGINT,
    annual_premium_lapsed_in_period DECIMAL(18, 2),
    contracts_in_force_full_period BIGINT,
    periods_in_force_full_period BIGINT,
    in_period_lapse_rate DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${t_mart_sensitivity} (
    period_scope STRING NOT NULL,
    population STRING NOT NULL,
    population_order INT,
    excludes STRING,
    suppressed BOOLEAN,
    suppression_reason STRING,
    periods BIGINT,
    annual_premium DECIMAL(18, 2),
    claims_cost DECIMAL(18, 2),
    claims_count BIGINT,
    exposure_years DOUBLE,
    claims_ratio DOUBLE,
    claim_frequency DOUBLE,
    claim_severity DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

-- SAMPLE ONLY. Built from silver.claim_type_sample; never joined to the policy-period fact.
CREATE TABLE IF NOT EXISTS ${t_mart_claim_type_sample} (
    claim_type STRING NOT NULL,
    is_sample BOOLEAN,
    sample_label STRING,
    suppressed BOOLEAN,
    suppression_reason STRING,
    contracts BIGINT,
    sample_rows BIGINT, -- deduplicated sample rows (silver.claim_type_sample)
    claims_cost_by_type DECIMAL(18, 2),
    avg_cost_per_sample_row DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;

-- API-ready view contract (docs/gold.md#api-ready-view). Materialized locally as a table;
-- on Databricks the same SELECT is a view. Only rows and values already in the marts.
CREATE TABLE IF NOT EXISTS ${t_api_segment_metrics} (
    dimension_type STRING NOT NULL,
    dimension_value STRING NOT NULL,
    maturity STRING NOT NULL,
    currency STRING,
    premium_basis STRING,
    headline_population STRING,
    suppressed BOOLEAN,
    headline_suppressed BOOLEAN,
    headline_contracts BIGINT,
    headline_periods BIGINT,
    headline_annual_premium DECIMAL(18, 2),
    headline_claims_cost DECIMAL(18, 2),
    headline_claims_count BIGINT,
    headline_exposure_years DOUBLE,
    headline_claims_ratio DOUBLE,
    headline_claim_frequency DOUBLE,
    headline_claim_severity DOUBLE,
    zero_exposure_suppressed BOOLEAN,
    zero_exposure_periods BIGINT,
    zero_exposure_annual_premium DECIMAL(18, 2),
    zero_exposure_claims_cost DECIMAL(18, 2),
    all_claims_ratio DOUBLE,
    row_hash STRING,
    gold_updated_at TIMESTAMP
) USING DELTA;
