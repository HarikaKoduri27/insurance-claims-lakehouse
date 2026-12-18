-- Governance metadata: comments and tags on schemas, Volumes, tables and sensitive columns.
-- Run with: python -m claims_lakehouse.databricks.governance --profile <p> --var ... apply
--
-- Tags:
--   claims_classification  governed (sql/databricks/tag_policies): restricted | internal | published
--   claims_personal_data   governed: exact_date | derived_value | band
--   class.date_of_birth, class.age  Databricks system governed tags, set without a value
--   data_layer, data_steward  free-form; data_steward names a role, never a person
-- The governed tag policies must exist first (docs/governance.md). Every statement sets a
-- value, so rerunning this file changes nothing. No comment or tag holds a data value.
-- Value-less tag statements end with a noqa marker: SQLFluff's Databricks dialect cannot parse them.

CREATE SCHEMA IF NOT EXISTS ${catalog}.governance
COMMENT 'Governance objects: column mask functions. Holds no data';

-- ---------------------------------------------------------------- schemas and Volumes

ALTER SCHEMA ${catalog}.landing SET TAGS ('data_layer' = 'landing', 'data_steward' = 'workspace_admins');
ALTER SCHEMA ${catalog}.bronze SET TAGS (
    'data_layer' = 'bronze', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
ALTER SCHEMA ${catalog}.silver SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
ALTER SCHEMA ${catalog}.restricted SET TAGS (
    'data_layer' = 'restricted', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
ALTER SCHEMA ${catalog}.gold SET TAGS ('data_layer' = 'gold', 'data_steward' = 'workspace_admins');
ALTER SCHEMA ${catalog}.governance SET TAGS ('data_layer' = 'governance', 'data_steward' = 'workspace_admins');

COMMENT ON VOLUME ${catalog}.landing.raw_files IS
'Landed CSV batches from data/landing/. Contains exact birth and licence dates. Owner only, never grant';
ALTER VOLUME ${catalog}.landing.raw_files SET TAGS (
    'data_layer' = 'landing', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
COMMENT ON VOLUME ${catalog}.landing.pipeline_state IS
'Auto Loader checkpoints, Bronze batch state, stage reports (counts and totals only)';
ALTER VOLUME ${catalog}.landing.pipeline_state SET TAGS (
    'data_layer' = 'landing', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

-- ---------------------------------------------------------------- Bronze

COMMENT ON TABLE ${catalog}.bronze.policy_period_raw IS
'Bronze: landed policy-period lines as exact source text, incl. exact dates. From Volume raw_files. Owner only';
ALTER TABLE ${catalog}.bronze.policy_period_raw SET TAGS (
    'data_layer' = 'bronze', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
COMMENT ON COLUMN ${catalog}.bronze.policy_period_raw.`Date_birth` IS
'Exact date of birth as source text. Read only by Silver, into restricted.policyholder_dates';
ALTER TABLE ${catalog}.bronze.policy_period_raw
    ALTER COLUMN `Date_birth` SET TAGS ('claims_personal_data' = 'exact_date');
ALTER TABLE ${catalog}.bronze.policy_period_raw ALTER COLUMN `Date_birth` SET TAGS ('class.date_of_birth'); -- noqa
COMMENT ON COLUMN ${catalog}.bronze.policy_period_raw.`Date_driving_licence` IS
'Exact driving-licence date as source text. Read only by Silver, into restricted.policyholder_dates';
ALTER TABLE ${catalog}.bronze.policy_period_raw
    ALTER COLUMN `Date_driving_licence` SET TAGS ('claims_personal_data' = 'exact_date');

COMMENT ON TABLE ${catalog}.bronze.policy_period_quarantine IS
'Bronze: lines quarantined at landing, with the reason; exact source text incl. exact dates. Owner only';
ALTER TABLE ${catalog}.bronze.policy_period_quarantine SET TAGS (
    'data_layer' = 'bronze', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
ALTER TABLE ${catalog}.bronze.policy_period_quarantine
    ALTER COLUMN `Date_birth` SET TAGS ('claims_personal_data' = 'exact_date');
ALTER TABLE ${catalog}.bronze.policy_period_quarantine ALTER COLUMN `Date_birth` SET TAGS ('class.date_of_birth'); -- noqa
ALTER TABLE ${catalog}.bronze.policy_period_quarantine
    ALTER COLUMN `Date_driving_licence` SET TAGS ('claims_personal_data' = 'exact_date');

COMMENT ON TABLE ${catalog}.bronze.claim_type_sample_raw IS
'Bronze: claim-type sample lines (claim cost by type) as exact source text. No personal dates';
ALTER TABLE ${catalog}.bronze.claim_type_sample_raw SET TAGS (
    'data_layer' = 'bronze', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

-- ---------------------------------------------------------------- Silver

COMMENT ON TABLE ${catalog}.silver.policy_period IS
'Silver: typed policy periods (DD-022 exposure). No exact dates: whole-year ages and bands only. Owner only';
ALTER TABLE ${catalog}.silver.policy_period SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON COLUMN ${catalog}.silver.policy_period.age_at_period_start IS
'Whole years of age at period start, derived from the restricted birth date (not stored here)';
ALTER TABLE ${catalog}.silver.policy_period
    ALTER COLUMN age_at_period_start SET TAGS ('claims_personal_data' = 'derived_value');
ALTER TABLE ${catalog}.silver.policy_period ALTER COLUMN age_at_period_start SET TAGS ('class.age'); -- noqa
COMMENT ON COLUMN ${catalog}.silver.policy_period.driving_experience_years IS
'Whole years since the driving licence at period start, derived from the restricted licence date';
ALTER TABLE ${catalog}.silver.policy_period
    ALTER COLUMN driving_experience_years SET TAGS ('claims_personal_data' = 'derived_value');
ALTER TABLE ${catalog}.silver.policy_period
    ALTER COLUMN age_band SET TAGS ('claims_personal_data' = 'band');
ALTER TABLE ${catalog}.silver.policy_period
    ALTER COLUMN experience_band SET TAGS ('claims_personal_data' = 'band');
COMMENT ON COLUMN ${catalog}.silver.policy_period.row_hash IS
'Change-detection hash over source fields incl. exact dates: treat as derived personal data';
ALTER TABLE ${catalog}.silver.policy_period
    ALTER COLUMN row_hash SET TAGS ('claims_personal_data' = 'derived_value');

COMMENT ON TABLE ${catalog}.silver.policy_period_parse_errors IS
'Silver: Bronze lines that failed parsing; raw fragments may include exact dates. Owner only';
ALTER TABLE ${catalog}.silver.policy_period_parse_errors SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);

COMMENT ON TABLE ${catalog}.silver.dim_contract_scd2 IS
'Silver: SCD Type 2 contract versions (channel, risk type, area, premium). Owner only';
ALTER TABLE ${catalog}.silver.dim_contract_scd2 SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

COMMENT ON TABLE ${catalog}.silver.claim_type_sample IS
'Silver: typed claim-type sample (claim cost by type, subset of contracts). Owner only';
ALTER TABLE ${catalog}.silver.claim_type_sample SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

COMMENT ON TABLE ${catalog}.silver.batch_log IS
'Silver: Bronze batches already processed (idempotency ledger). No personal data';
ALTER TABLE ${catalog}.silver.batch_log SET TAGS (
    'data_layer' = 'silver', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

-- ---------------------------------------------------------------- restricted

COMMENT ON TABLE ${catalog}.restricted.policyholder_dates IS
'Restricted: exact birth and licence dates, one row per contract. Masked outside the authorized group. Never grant';
ALTER TABLE ${catalog}.restricted.policyholder_dates SET TAGS (
    'data_layer' = 'restricted', 'claims_classification' = 'restricted', 'data_steward' = 'workspace_admins'
);
COMMENT ON COLUMN ${catalog}.restricted.policyholder_dates.contract_id IS
'Internal contract number from the source (not a natural identifier)';
COMMENT ON COLUMN ${catalog}.restricted.policyholder_dates.birth_date IS
'Exact date of birth. NULL outside the authorized group (mask governance.mask_exact_date)';
ALTER TABLE ${catalog}.restricted.policyholder_dates
    ALTER COLUMN birth_date SET TAGS ('claims_personal_data' = 'exact_date');
ALTER TABLE ${catalog}.restricted.policyholder_dates ALTER COLUMN birth_date SET TAGS ('class.date_of_birth'); -- noqa
COMMENT ON COLUMN ${catalog}.restricted.policyholder_dates.licence_date IS
'Exact driving-licence date. NULL outside the authorized group (mask governance.mask_exact_date)';
ALTER TABLE ${catalog}.restricted.policyholder_dates
    ALTER COLUMN licence_date SET TAGS ('claims_personal_data' = 'exact_date');
COMMENT ON COLUMN ${catalog}.restricted.policyholder_dates.row_hash IS
'Change-detection hash over the dates: derived personal data';
ALTER TABLE ${catalog}.restricted.policyholder_dates
    ALTER COLUMN row_hash SET TAGS ('claims_personal_data' = 'derived_value');

-- ---------------------------------------------------------------- Gold: internal

COMMENT ON TABLE ${catalog}.gold.fact_policy_period IS
'Gold fact: one row per contract and period (premium, claims, exposure, flags). Row-level, internal, owner only';
ALTER TABLE ${catalog}.gold.fact_policy_period SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON COLUMN ${catalog}.gold.fact_policy_period.annual_premium IS
'Annual premium in euros after taxes and expenses (not earned premium)';
COMMENT ON COLUMN ${catalog}.gold.fact_policy_period.claims_cost IS
'Claims cost in euros in the period';
COMMENT ON COLUMN ${catalog}.gold.fact_policy_period.exposure_years IS
'Exposure in years under the DD-022 rules (0 for zero-exposure periods)';

COMMENT ON TABLE ${catalog}.gold.dim_contract IS
'Gold dimension: SCD Type 2 contract versions from Silver. Row-level, internal, owner only';
ALTER TABLE ${catalog}.gold.dim_contract SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.dim_renewal_month IS
'Gold dimension: renewal calendar month, quarter and maturity';
ALTER TABLE ${catalog}.gold.dim_renewal_month SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.dim_vehicle_band IS
'Gold dimension: vehicle age, power, fuel and value bands (no exact vehicle attributes)';
ALTER TABLE ${catalog}.gold.dim_vehicle_band SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.dim_driver_band IS
'Gold dimension: driver age band x driving-experience band (bands only, no ages or dates)';
ALTER TABLE ${catalog}.gold.dim_driver_band SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
ALTER TABLE ${catalog}.gold.dim_driver_band
    ALTER COLUMN age_band SET TAGS ('claims_personal_data' = 'band');
ALTER TABLE ${catalog}.gold.dim_driver_band
    ALTER COLUMN experience_band SET TAGS ('claims_personal_data' = 'band');
COMMENT ON TABLE ${catalog}.gold.dim_area IS 'Gold dimension: area code and label';
ALTER TABLE ${catalog}.gold.dim_area SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.dim_channel IS 'Gold dimension: distribution channel code and label';
ALTER TABLE ${catalog}.gold.dim_channel SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.dim_risk_type IS 'Gold dimension: risk type code and label';
ALTER TABLE ${catalog}.gold.dim_risk_type SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'internal', 'data_steward' = 'workspace_admins'
);

-- ---------------------------------------------------------------- Gold: published marts

COMMENT ON TABLE ${catalog}.gold.mart_portfolio_monthly IS
'Gold published mart: portfolio by renewal month. Groups under 10 contracts suppressed (NULL, flagged)';
ALTER TABLE ${catalog}.gold.mart_portfolio_monthly SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.mart_segment IS
'Gold published mart: metrics by segment (bands, area, channel, risk type). Groups under 10 contracts suppressed';
ALTER TABLE ${catalog}.gold.mart_segment SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.mart_lapse_retention IS
'Gold published mart: lapse and retention by renewal month. Groups under 10 contracts suppressed';
ALTER TABLE ${catalog}.gold.mart_lapse_retention SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.mart_sensitivity IS
'Gold published mart: totals under alternative population definitions. Groups under 10 contracts suppressed';
ALTER TABLE ${catalog}.gold.mart_sensitivity SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.mart_claim_type_sample IS
'Gold published mart: SAMPLE ONLY claim cost by claim type, not portfolio totals. Small groups suppressed';
ALTER TABLE ${catalog}.gold.mart_claim_type_sample SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
COMMENT ON TABLE ${catalog}.gold.api_segment_metrics IS
'Gold published API table: segment metrics read only from the published marts. Suppression carried over';
ALTER TABLE ${catalog}.gold.api_segment_metrics SET TAGS (
    'data_layer' = 'gold', 'claims_classification' = 'published', 'data_steward' = 'workspace_admins'
);
