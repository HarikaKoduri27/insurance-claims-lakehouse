-- SCD Type 2 contract dimension, built from the contract's renewal records.
--
-- Change detection, period by period in renewal order:
--   * the tracked attributes are annual_premium, policies_in_force, lapse_count
--     (the ones that change across renewals); their hash is compared with the
--     previous observed period's hash;
--   * a new version starts at the first period, when the hash changes, or when the
--     period does not start on the previous period's end date (a continuity gap).
--     A gap is never filled: the version before it expires at its last period end,
--     and gap_days_before on the next version reports the gap;
--   * effective_from = first period start of the version; effective_to (exclusive) =
--     last period end of the version, or 9999-12-31 for the current version;
--   * contract_version_key = xxhash64(contract_id, effective_from): a deterministic
--     surrogate key, so a rebuild gives the same keys.
-- Versions of affected contracts are rebuilt from Silver periods and merged: unchanged
-- versions are untouched, changed ones updated, new ones inserted, and versions that
-- no longer exist (for example split by a late-arriving period) deleted.

CREATE OR REPLACE TEMP VIEW dim_contract_new AS
WITH periods AS (
    SELECT
        p.*,
        sha2(
            to_json(named_struct('premium', p.annual_premium, 'pif', p.policies_in_force, 'lapse', p.lapse_count)),
            256
        ) AS attr_hash
    FROM ${t_policy_period} AS p
    LEFT SEMI JOIN silver_affected_contracts AS a ON p.contract_id = a.contract_id
),

breaks AS (
    SELECT
        p.*,
        lag(p.attr_hash) OVER (PARTITION BY p.contract_id ORDER BY p.period_start_date) AS prev_attr_hash
    FROM periods AS p
),

flagged AS (
    SELECT
        b.*,
        CASE
            WHEN b.prev_attr_hash IS NULL THEN 'first_period'
            WHEN b.gap_days_from_prior <> 0 THEN 'continuity_gap'
            WHEN b.attr_hash <> b.prev_attr_hash THEN 'attribute_change'
        END AS change_reason
    FROM breaks AS b
),

numbered AS (
    SELECT
        f.*,
        sum(CASE WHEN f.change_reason IS NOT NULL THEN 1 ELSE 0 END) OVER (
            PARTITION BY f.contract_id ORDER BY f.period_start_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS version_number
    FROM flagged AS f
),

versions AS (
    SELECT
        contract_id,
        cast(version_number AS INT) AS version_number,
        cast(count(*) AS INT) AS periods_in_version,
        min(period_start_date) AS effective_from,
        max(period_end_date) AS last_period_end_date,
        min_by(change_reason, period_start_date) AS change_reason,
        min_by(gap_days_from_prior, period_start_date) AS gap_days_before,
        min_by(annual_premium, period_start_date) AS annual_premium,
        min_by(policies_in_force, period_start_date) AS policies_in_force,
        min_by(lapse_count, period_start_date) AS lapse_count,
        min_by(contract_start_date, period_start_date) AS contract_start_date,
        min_by(distribution_channel, period_start_date) AS distribution_channel,
        min_by(risk_type, period_start_date) AS risk_type,
        min_by(area, period_start_date) AS area,
        min_by(has_second_driver, period_start_date) AS has_second_driver,
        min_by(record_origin, period_start_date) AS record_origin
    FROM numbered
    GROUP BY contract_id, version_number
),

final AS (
    -- Same column order as the dimension table (the merge source unions both).
    SELECT
        xxhash64(v.contract_id, v.effective_from) AS contract_version_key,
        v.contract_id,
        v.version_number,
        v.effective_from,
        CASE
            WHEN v.version_number = max(v.version_number) OVER (PARTITION BY v.contract_id)
                THEN DATE '9999-12-31'
            ELSE v.last_period_end_date
        END AS effective_to,
        v.version_number = max(v.version_number) OVER (PARTITION BY v.contract_id) AS is_current,
        v.change_reason,
        v.periods_in_version,
        v.last_period_end_date,
        v.gap_days_before,
        v.annual_premium,
        v.policies_in_force,
        v.lapse_count,
        v.contract_start_date,
        v.distribution_channel,
        v.risk_type,
        v.area,
        v.has_second_driver,
        v.record_origin
    FROM versions AS v
)

SELECT
    final.*,
    sha2(to_json(struct(final.*)), 256) AS row_hash
FROM final;

-- Existing versions of affected contracts that the rebuild no longer produces.
CREATE OR REPLACE TEMP VIEW dim_contract_merge_source AS
SELECT
    n.*,
    FALSE AS is_obsolete
FROM dim_contract_new AS n
UNION ALL
SELECT
    o.contract_version_key,
    o.contract_id,
    o.version_number,
    o.effective_from,
    o.effective_to,
    o.is_current,
    o.change_reason,
    o.periods_in_version,
    o.last_period_end_date,
    o.gap_days_before,
    o.annual_premium,
    o.policies_in_force,
    o.lapse_count,
    o.contract_start_date,
    o.distribution_channel,
    o.risk_type,
    o.area,
    o.has_second_driver,
    o.record_origin,
    o.row_hash,
    TRUE AS is_obsolete
FROM ${t_dim_contract} AS o
LEFT SEMI JOIN silver_affected_contracts AS a ON o.contract_id = a.contract_id
LEFT ANTI JOIN dim_contract_new AS n ON o.contract_version_key = n.contract_version_key;

MERGE INTO ${t_dim_contract} AS t
USING dim_contract_merge_source AS s
    ON t.contract_version_key = s.contract_version_key
WHEN MATCHED AND s.is_obsolete THEN DELETE
WHEN MATCHED AND s.row_hash <> t.row_hash THEN
    UPDATE
        SET
            t.contract_id = s.contract_id,
            t.version_number = s.version_number,
            t.effective_from = s.effective_from,
            t.effective_to = s.effective_to,
            t.is_current = s.is_current,
            t.change_reason = s.change_reason,
            t.periods_in_version = s.periods_in_version,
            t.last_period_end_date = s.last_period_end_date,
            t.gap_days_before = s.gap_days_before,
            t.annual_premium = s.annual_premium,
            t.policies_in_force = s.policies_in_force,
            t.lapse_count = s.lapse_count,
            t.contract_start_date = s.contract_start_date,
            t.distribution_channel = s.distribution_channel,
            t.risk_type = s.risk_type,
            t.area = s.area,
            t.has_second_driver = s.has_second_driver,
            t.record_origin = s.record_origin,
            t.row_hash = s.row_hash,
            t.silver_updated_at = current_timestamp()
WHEN NOT MATCHED AND NOT s.is_obsolete THEN INSERT (
    contract_version_key, contract_id, version_number, effective_from, effective_to, is_current,
    change_reason, periods_in_version, last_period_end_date, gap_days_before, annual_premium,
    policies_in_force, lapse_count, contract_start_date, distribution_channel, risk_type, area,
    has_second_driver, record_origin, row_hash, silver_updated_at
) VALUES (
    s.contract_version_key, s.contract_id, s.version_number, s.effective_from, s.effective_to, s.is_current,
    s.change_reason, s.periods_in_version, s.last_period_end_date, s.gap_days_before, s.annual_premium,
    s.policies_in_force, s.lapse_count, s.contract_start_date, s.distribution_channel, s.risk_type, s.area,
    s.has_second_driver, s.record_origin, s.row_hash, current_timestamp()
);
