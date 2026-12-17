-- Contracts touched by this run, and every known period of those contracts: the periods
-- already in Silver plus the newly staged ones. Derived attributes that look across a
-- contract's periods (period_seq, prior_* features, continuity) are recomputed for
-- these contracts only.

CREATE OR REPLACE TEMP VIEW silver_affected_contracts AS
SELECT DISTINCT contract_id FROM stg_pp;

CREATE OR REPLACE TEMP VIEW pp_combined AS
SELECT * EXCEPT (version_rank)
FROM (
    SELECT
        *,
        -- The newest landed version of each key wins, so an older batch replayed
        -- after a newer one can never overwrite it.
        row_number() OVER (
            PARTITION BY contract_id, period_start_date
            ORDER BY landed_at DESC, batch_id DESC
        ) AS version_rank
    FROM (
        SELECT
            p.contract_id,
            p.period_start_date,
            p.period_end_date,
            p.contract_start_date,
            p.distribution_channel,
            p.policies_in_force,
            p.lapse_count,
            p.contract_lapse_date,
            p.annual_premium,
            p.claims_cost,
            p.claims_count,
            p.risk_type,
            p.area,
            p.has_second_driver,
            p.registration_year,
            p.power_hp,
            p.power_missing,
            p.cylinder_cc,
            p.vehicle_value_2019,
            p.doors,
            p.fuel_type,
            p.length_m,
            p.weight_kg,
            p.parse_error_columns,
            p.record_origin,
            p.batch_id,
            p.source_file,
            p.source_sha256,
            p.landing_file,
            p.landing_line_number,
            p.landed_at,
            p.bronze_ingested_at
        FROM ${t_policy_period} AS p
        LEFT SEMI JOIN silver_affected_contracts AS a ON p.contract_id = a.contract_id
        UNION ALL
        SELECT
            s.contract_id,
            s.period_start_date,
            s.period_end_date,
            s.contract_start_date,
            s.distribution_channel,
            s.policies_in_force,
            s.lapse_count,
            s.contract_lapse_date,
            s.annual_premium,
            s.claims_cost,
            s.claims_count,
            s.risk_type,
            s.area,
            s.has_second_driver,
            s.registration_year,
            s.power_hp,
            s.power_missing,
            s.cylinder_cc,
            s.vehicle_value_2019,
            s.doors,
            s.fuel_type,
            s.length_m,
            s.weight_kg,
            s.parse_error_columns,
            s.record_origin,
            s.batch_id,
            s.source_file,
            s.source_sha256,
            s.landing_file,
            s.landing_line_number,
            s.landed_at,
            s.bronze_ingested_at
        FROM stg_pp AS s
    ) AS all_versions
) AS ranked
WHERE version_rank = 1;
