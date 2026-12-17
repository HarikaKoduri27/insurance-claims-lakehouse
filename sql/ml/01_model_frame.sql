-- ML model frame (step 9): one row per Silver policy period.
-- Selects only the key, the split and population flags, the exposure offset, the two
-- targets and the allow-listed features (claims_lakehouse/ml/features.py). Nothing else
-- from Silver reaches Python: snapshot, look-ahead, lapse-outcome and exact-date columns
-- are never selected.
--   * bands only for driver and vehicle (no whole-year ages, no dates);
--   * prior_* are Silver window features over strictly earlier periods of the contract;
--   * prior_policies_in_force is the previous period's value (the current period's
--     count is concurrent with the outcome and is not used).

SELECT
    p.contract_id,
    p.period_start_date,
    p.renewal_year * 100 + p.renewal_month AS renewal_month_key,
    p.is_mature,
    NOT p.lapsed_at_renewal AND NOT p.lapse_before_period AS in_headline,
    p.exposure_years,
    p.claims_count,
    cast(p.claims_cost AS DOUBLE) AS claims_cost,
    coalesce(p.age_band, 'unknown') AS age_band,
    coalesce(p.experience_band, 'unknown') AS experience_band,
    coalesce(p.risk_type, 'unknown') AS risk_type,
    coalesce(p.area, 'unknown') AS area,
    coalesce(p.distribution_channel, 'unknown') AS distribution_channel,
    coalesce(p.vehicle_age_band, 'unknown') AS vehicle_age_band,
    coalesce(p.power_band, 'unknown') AS power_band,
    coalesce(p.fuel_type, 'unknown') AS fuel_type,
    p.prior_periods_observed,
    p.prior_claims_count,
    cast(p.prior_claims_cost AS DOUBLE) AS prior_claims_cost,
    coalesce(p.prior_policies_in_force, 0) AS prior_policies_in_force,
    p.record_origin
FROM ${t_policy_period} AS p
ORDER BY p.contract_id, p.period_start_date;
