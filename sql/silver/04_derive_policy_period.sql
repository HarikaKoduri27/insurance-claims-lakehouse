-- Derived attributes for every period in pp_combined (docs/silver.md, DD-009, DD-010).
--
-- Leakage rules enforced here:
--   * prior_* features use ONLY earlier periods of the same contract: every window ends
--     at 1 PRECEDING, so a later or changed future period cannot change them;
--   * N_claims_history, R_Claims_history, Seniority, Max_policies, Max_products and
--     Payment are not read at all (Bronze-only);
--   * exact birth and licence dates are read from the restricted table only to compute
--     whole-year ages and bands; they are not output.

CREATE OR REPLACE TEMP VIEW pp_derived AS
WITH windowed AS (
    SELECT
        c.*,
        d.birth_date,
        d.licence_date,
        row_number() OVER contract_order AS period_seq,
        count(*) OVER earlier_periods AS prior_periods_observed,
        coalesce(sum(c.claims_count) OVER earlier_periods, 0) AS prior_claims_count,
        coalesce(sum(c.claims_cost) OVER earlier_periods, 0) AS prior_claims_cost,
        lag(c.policies_in_force) OVER contract_order AS prior_policies_in_force,
        datediff(c.period_start_date, lag(c.period_end_date) OVER contract_order) AS gap_days_from_prior
    FROM pp_combined AS c
    LEFT JOIN ${t_policyholder_dates} AS d ON c.contract_id = d.contract_id
    WINDOW
        contract_order AS (PARTITION BY c.contract_id ORDER BY c.period_start_date),
        earlier_periods AS (
            PARTITION BY c.contract_id ORDER BY c.period_start_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        )
),

flags AS (
    SELECT
        w.*,
        cast(floor(months_between(w.period_start_date, w.birth_date) / 12) AS INT) AS age_at_period_start,
        cast(floor(months_between(w.period_start_date, w.licence_date) / 12) AS INT) AS driving_experience_years,
        coalesce(w.contract_lapse_date = w.period_start_date, FALSE) AS lapsed_at_renewal,
        coalesce(
            w.contract_lapse_date > w.period_start_date AND w.contract_lapse_date < w.period_end_date, FALSE
        ) AS lapse_in_period,
        coalesce(w.contract_lapse_date < w.period_start_date, FALSE) AS lapse_before_period,
        year(w.period_start_date) - w.registration_year AS vehicle_age_years
    FROM windowed AS w
),

exposure AS (
    SELECT
        f.*,
        -- Earliest of: next renewal, a lapse inside the period, the data cut-off.
        -- Zero exposure when the contract was never at risk in the period: it lapsed on
        -- the renewal date (DD-010) or before the period began (DD-022).
        CASE
            WHEN f.lapsed_at_renewal OR f.lapse_before_period THEN f.period_start_date
            ELSE least(
                f.period_end_date,
                CASE WHEN f.lapse_in_period THEN f.contract_lapse_date END,
                DATE '${data_cutoff}'
            )
        END AS observed_end_date
    FROM flags AS f
),

final AS (
    SELECT
        e.contract_id,
        e.period_start_date,
        e.period_end_date,
        e.contract_start_date,
        e.distribution_channel,
        e.policies_in_force,
        e.lapse_count,
        e.contract_lapse_date,
        e.annual_premium,
        e.claims_cost,
        e.claims_count,
        e.risk_type,
        e.area,
        e.has_second_driver,
        e.registration_year,
        e.power_hp,
        e.power_missing,
        e.cylinder_cc,
        e.vehicle_value_2019,
        e.doors,
        e.fuel_type,
        e.length_m,
        e.weight_kg,
        year(e.period_start_date) AS renewal_year,
        month(e.period_start_date) AS renewal_month,
        cast(e.period_seq AS INT) AS period_seq,
        e.gap_days_from_prior,
        coalesce(e.contract_start_date = e.period_start_date, FALSE) AS is_new_business,
        e.lapsed_at_renewal,
        e.lapse_in_period,
        e.lapse_before_period,
        e.observed_end_date,
        round(greatest(datediff(e.observed_end_date, e.period_start_date), 0) / 365.25, 6) AS exposure_years,
        coalesce(e.period_end_date <= DATE '${data_cutoff}', FALSE) AS is_mature,
        e.age_at_period_start,
        CASE
            WHEN e.age_at_period_start IS NULL THEN NULL
            WHEN e.age_at_period_start < 18 THEN 'under_18'
            WHEN e.age_at_period_start <= 24 THEN '18-24'
            WHEN e.age_at_period_start <= 34 THEN '25-34'
            WHEN e.age_at_period_start <= 44 THEN '35-44'
            WHEN e.age_at_period_start <= 54 THEN '45-54'
            WHEN e.age_at_period_start <= 64 THEN '55-64'
            WHEN e.age_at_period_start <= 74 THEN '65-74'
            ELSE '75+'
        END AS age_band,
        e.driving_experience_years,
        CASE
            WHEN e.driving_experience_years IS NULL THEN NULL
            WHEN e.driving_experience_years <= 2 THEN '0-2'
            WHEN e.driving_experience_years <= 5 THEN '3-5'
            WHEN e.driving_experience_years <= 10 THEN '6-10'
            WHEN e.driving_experience_years <= 20 THEN '11-20'
            WHEN e.driving_experience_years <= 30 THEN '21-30'
            ELSE '31+'
        END AS experience_band,
        e.vehicle_age_years,
        CASE
            WHEN e.vehicle_age_years IS NULL THEN NULL
            WHEN e.vehicle_age_years <= 2 THEN '0-2'
            WHEN e.vehicle_age_years <= 5 THEN '3-5'
            WHEN e.vehicle_age_years <= 10 THEN '6-10'
            WHEN e.vehicle_age_years <= 15 THEN '11-15'
            ELSE '16+'
        END AS vehicle_age_band,
        CASE
            WHEN e.power_hp IS NULL THEN 'missing'
            WHEN e.power_hp < 75 THEN '<75'
            WHEN e.power_hp < 100 THEN '75-99'
            WHEN e.power_hp < 130 THEN '100-129'
            WHEN e.power_hp < 170 THEN '130-169'
            ELSE '170+'
        END AS power_band,
        CASE
            WHEN e.vehicle_value_2019 IS NULL THEN NULL
            WHEN e.vehicle_value_2019 < 5000 THEN '<5k'
            WHEN e.vehicle_value_2019 < 10000 THEN '5-10k'
            WHEN e.vehicle_value_2019 < 20000 THEN '10-20k'
            WHEN e.vehicle_value_2019 < 30000 THEN '20-30k'
            ELSE '30k+'
        END AS vehicle_value_band,
        cast(e.prior_periods_observed AS INT) AS prior_periods_observed,
        cast(e.prior_claims_count AS INT) AS prior_claims_count,
        cast(e.prior_claims_cost AS DECIMAL(16, 2)) AS prior_claims_cost,
        e.prior_policies_in_force,
        e.parse_error_columns,
        e.record_origin,
        e.batch_id,
        e.source_file,
        e.source_sha256,
        e.landing_file,
        e.landing_line_number,
        e.landed_at,
        e.bronze_ingested_at
    FROM exposure AS e
)

SELECT
    final.*,
    sha2(to_json(struct(final.*)), 256) AS row_hash,
    current_timestamp() AS silver_updated_at
FROM final;
