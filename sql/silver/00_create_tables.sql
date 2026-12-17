-- Silver tables (Delta). Placeholders ${t_*} are table identifiers: a Unity Catalog
-- name on Databricks, delta.`<path>` locally. Re-running this file changes nothing.

-- One row per policy period, key (contract_id, period_start_date). Typed, renamed,
-- with derived attributes. Holds NO exact birth or licence dates.
CREATE TABLE IF NOT EXISTS ${t_policy_period} (
    contract_id BIGINT NOT NULL,
    period_start_date DATE NOT NULL,
    period_end_date DATE,
    contract_start_date DATE,
    distribution_channel STRING,
    policies_in_force INT,
    lapse_count INT,
    contract_lapse_date DATE,
    annual_premium DECIMAL(12, 2),
    claims_cost DECIMAL(14, 2),
    claims_count INT,
    risk_type STRING,
    area STRING,
    has_second_driver BOOLEAN,
    registration_year INT,
    power_hp INT,
    power_missing BOOLEAN,
    cylinder_cc INT,
    vehicle_value_2019 DECIMAL(12, 2),
    doors INT,
    fuel_type STRING,
    length_m DECIMAL(5, 3),
    weight_kg INT,
    renewal_year INT,
    renewal_month INT,
    period_seq INT,
    gap_days_from_prior INT,
    is_new_business BOOLEAN,
    lapsed_at_renewal BOOLEAN,
    lapse_in_period BOOLEAN,
    lapse_before_period BOOLEAN,
    observed_end_date DATE,
    exposure_years DOUBLE,
    is_mature BOOLEAN,
    age_at_period_start INT,
    age_band STRING,
    driving_experience_years INT,
    experience_band STRING,
    vehicle_age_years INT,
    vehicle_age_band STRING,
    power_band STRING,
    vehicle_value_band STRING,
    prior_periods_observed INT,
    prior_claims_count INT,
    prior_claims_cost DECIMAL(16, 2),
    prior_policies_in_force INT,
    parse_error_columns ARRAY<STRING>,
    record_origin STRING,
    batch_id STRING,
    source_file STRING,
    source_sha256 STRING,
    landing_file STRING,
    landing_line_number INT,
    landed_at TIMESTAMP,
    bronze_ingested_at TIMESTAMP,
    row_hash STRING,
    silver_updated_at TIMESTAMP
) USING DELTA;

-- Exact personal dates, one row per contract (constant per contract in the source).
-- Restricted schema; Unity Catalog column masks are a later step.
CREATE TABLE IF NOT EXISTS ${t_policyholder_dates} (
    contract_id BIGINT NOT NULL,
    birth_date DATE,
    licence_date DATE,
    record_origin STRING,
    batch_id STRING,
    landed_at TIMESTAMP,
    row_hash STRING,
    silver_updated_at TIMESTAMP
) USING DELTA;

-- Bronze rows that cannot become a policy period (key unparseable or rescued line).
CREATE TABLE IF NOT EXISTS ${t_parse_errors} (
    batch_id STRING NOT NULL,
    landing_file STRING NOT NULL,
    landing_line_number INT NOT NULL,
    raw_id STRING,
    raw_period_start STRING,
    error_reason STRING,
    rescued_data STRING,
    record_origin STRING,
    silver_updated_at TIMESTAMP
) USING DELTA;

-- SCD Type 2 contract dimension, rebuilt per affected contract from its periods.
CREATE TABLE IF NOT EXISTS ${t_dim_contract} (
    contract_version_key BIGINT NOT NULL,
    contract_id BIGINT NOT NULL,
    version_number INT,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN,
    change_reason STRING,
    periods_in_version INT,
    last_period_end_date DATE,
    gap_days_before INT,
    annual_premium DECIMAL(12, 2),
    policies_in_force INT,
    lapse_count INT,
    contract_start_date DATE,
    distribution_channel STRING,
    risk_type STRING,
    area STRING,
    has_second_driver BOOLEAN,
    record_origin STRING,
    row_hash STRING,
    silver_updated_at TIMESTAMP
) USING DELTA;

-- Curated claim-type SAMPLE. Exact duplicates removed. Never joined to policy_period.
CREATE TABLE IF NOT EXISTS ${t_claim_type_sample} (
    contract_id BIGINT,
    claims_cost_year DECIMAL(14, 2),
    claims_cost_by_type DECIMAL(14, 2),
    claim_type STRING,
    source_row_count INT,
    is_sample BOOLEAN,
    record_origin STRING,
    batch_id STRING,
    silver_updated_at TIMESTAMP
) USING DELTA;

-- Bronze batches already merged into Silver.
CREATE TABLE IF NOT EXISTS ${t_batch_log} (
    batch_id STRING NOT NULL,
    bronze_rows BIGINT,
    processed_at TIMESTAMP
) USING DELTA;
