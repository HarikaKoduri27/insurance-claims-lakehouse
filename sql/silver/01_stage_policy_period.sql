-- Stage the Bronze rows of the batches being processed (temp view silver_input_batches,
-- created by the runner) into typed rows.
--
-- Parsing rules (docs/silver.md):
--   * literal 'NA' and the empty string become NULL, explicitly, before any cast;
--   * dates must match DD/MM/YYYY exactly and be real calendar dates;
--   * integers must be digits only; amounts must have at most 2 decimals
--     (Length: 3), so no value is ever rounded by a cast;
--   * codes map to labels; an unknown code is a parse failure;
--   * a non-null source value that fails its rule becomes NULL and its column name is
--     recorded in parse_error_columns (the row is kept);
--   * a row whose key (ID, Date_last_renewal) cannot be parsed, or a line Bronze
--     rescued, cannot be a policy period: it goes to the parse-error table.

CREATE OR REPLACE TEMP VIEW stg_pp_raw AS
SELECT
    b.batch_id,
    b.record_origin,
    b.source_file,
    b.source_sha256,
    b.landing_file,
    b.landing_line_number,
    b.landed_at,
    b.ingested_at AS bronze_ingested_at,
    b._rescued_data AS rescued_data,
    b.id AS raw_id,
    b.date_last_renewal AS raw_period_start,
    nullif(nullif(b.id, 'NA'), '') AS v_id,
    nullif(nullif(b.date_start_contract, 'NA'), '') AS v_start_contract,
    nullif(nullif(b.date_last_renewal, 'NA'), '') AS v_last_renewal,
    nullif(nullif(b.date_next_renewal, 'NA'), '') AS v_next_renewal,
    nullif(nullif(b.date_birth, 'NA'), '') AS v_birth,
    nullif(nullif(b.date_driving_licence, 'NA'), '') AS v_licence,
    nullif(nullif(b.distribution_channel, 'NA'), '') AS v_channel,
    nullif(nullif(b.policies_in_force, 'NA'), '') AS v_policies,
    nullif(nullif(b.lapse, 'NA'), '') AS v_lapse,
    nullif(nullif(b.date_lapse, 'NA'), '') AS v_date_lapse,
    nullif(nullif(b.premium, 'NA'), '') AS v_premium,
    nullif(nullif(b.cost_claims_year, 'NA'), '') AS v_cost,
    nullif(nullif(b.n_claims_year, 'NA'), '') AS v_claims,
    nullif(nullif(b.type_risk, 'NA'), '') AS v_risk,
    nullif(nullif(b.area, 'NA'), '') AS v_area,
    nullif(nullif(b.second_driver, 'NA'), '') AS v_second,
    nullif(nullif(b.year_matriculation, 'NA'), '') AS v_registration,
    nullif(nullif(b.power, 'NA'), '') AS v_power,
    nullif(nullif(b.cylinder_capacity, 'NA'), '') AS v_cylinder,
    nullif(nullif(b.value_vehicle, 'NA'), '') AS v_value,
    nullif(nullif(b.n_doors, 'NA'), '') AS v_doors,
    nullif(nullif(b.type_fuel, 'NA'), '') AS v_fuel,
    nullif(nullif(b.length, 'NA'), '') AS v_length,
    nullif(nullif(b.weight, 'NA'), '') AS v_weight
FROM ${t_bronze_policy_period} AS b
LEFT SEMI JOIN silver_input_batches AS i ON b.batch_id = i.batch_id;

CREATE OR REPLACE TEMP VIEW stg_pp_typed AS
WITH typed AS (
    SELECT
        r.*,
        CASE WHEN r.v_id RLIKE '^[0-9]{1,18}$' THEN cast(r.v_id AS BIGINT) END AS contract_id,
        CASE
            WHEN r.v_last_renewal RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_last_renewal, 'dd/MM/yyyy') AS DATE)
        END AS period_start_date,
        CASE
            WHEN r.v_next_renewal RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_next_renewal, 'dd/MM/yyyy') AS DATE)
        END AS period_end_date,
        CASE
            WHEN r.v_start_contract RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_start_contract, 'dd/MM/yyyy') AS DATE)
        END AS contract_start_date,
        CASE
            WHEN r.v_birth RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_birth, 'dd/MM/yyyy') AS DATE)
        END AS birth_date,
        CASE
            WHEN r.v_licence RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_licence, 'dd/MM/yyyy') AS DATE)
        END AS licence_date,
        CASE
            WHEN r.v_date_lapse RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN cast(try_to_timestamp(r.v_date_lapse, 'dd/MM/yyyy') AS DATE)
        END AS contract_lapse_date,
        CASE r.v_channel WHEN '0' THEN 'agent' WHEN '1' THEN 'broker' END AS distribution_channel,
        CASE WHEN r.v_policies RLIKE '^[0-9]{1,9}$' THEN cast(r.v_policies AS INT) END AS policies_in_force,
        CASE WHEN r.v_lapse RLIKE '^[0-9]{1,9}$' THEN cast(r.v_lapse AS INT) END AS lapse_count,
        CASE
            WHEN r.v_premium RLIKE '^[0-9]{1,10}([.][0-9]{1,2})?$' THEN cast(r.v_premium AS DECIMAL(12, 2))
        END AS annual_premium,
        CASE
            WHEN r.v_cost RLIKE '^[0-9]{1,12}([.][0-9]{1,2})?$' THEN cast(r.v_cost AS DECIMAL(14, 2))
        END AS claims_cost,
        CASE WHEN r.v_claims RLIKE '^[0-9]{1,9}$' THEN cast(r.v_claims AS INT) END AS claims_count,
        CASE r.v_risk
            WHEN '1' THEN 'motorbike'
            WHEN '2' THEN 'van'
            WHEN '3' THEN 'passenger_car'
            WHEN '4' THEN 'agricultural'
        END AS risk_type,
        CASE r.v_area WHEN '0' THEN 'rural' WHEN '1' THEN 'urban' END AS area,
        CASE r.v_second WHEN '0' THEN FALSE WHEN '1' THEN TRUE END AS has_second_driver,
        CASE WHEN r.v_registration RLIKE '^[0-9]{4}$' THEN cast(r.v_registration AS INT) END AS registration_year,
        -- Structural gap (DD-016): Power = 0 with no fuel type means "not applicable".
        coalesce(r.v_power = '0' AND r.v_fuel IS NULL, FALSE) AS power_missing,
        CASE
            WHEN r.v_power = '0' AND r.v_fuel IS NULL THEN NULL
            WHEN r.v_power RLIKE '^[0-9]{1,9}$' THEN cast(r.v_power AS INT)
        END AS power_hp,
        CASE WHEN r.v_cylinder RLIKE '^[0-9]{1,9}$' THEN cast(r.v_cylinder AS INT) END AS cylinder_cc,
        CASE
            WHEN r.v_value RLIKE '^[0-9]{1,10}([.][0-9]{1,2})?$' THEN cast(r.v_value AS DECIMAL(12, 2))
        END AS vehicle_value_2019,
        CASE WHEN r.v_doors RLIKE '^[0-9]{1,9}$' THEN cast(r.v_doors AS INT) END AS doors,
        CASE r.v_fuel WHEN 'P' THEN 'petrol' WHEN 'D' THEN 'diesel' END AS fuel_type,
        CASE WHEN r.v_length RLIKE '^[0-9]{1,2}([.][0-9]{1,3})?$' THEN cast(r.v_length AS DECIMAL(5, 3)) END
            AS length_m,
        CASE WHEN r.v_weight RLIKE '^[0-9]{1,9}$' THEN cast(r.v_weight AS INT) END AS weight_kg
    FROM stg_pp_raw AS r
)

SELECT
    t.*,
    (t.rescued_data IS NULL AND t.contract_id IS NOT NULL AND t.period_start_date IS NOT NULL) AS key_ok,
    filter(
        array(
            CASE WHEN t.v_start_contract IS NOT NULL AND t.contract_start_date IS NULL THEN 'contract_start_date' END,
            CASE WHEN t.v_next_renewal IS NOT NULL AND t.period_end_date IS NULL THEN 'period_end_date' END,
            CASE WHEN t.v_birth IS NOT NULL AND t.birth_date IS NULL THEN 'birth_date' END,
            CASE WHEN t.v_licence IS NOT NULL AND t.licence_date IS NULL THEN 'licence_date' END,
            CASE WHEN t.v_date_lapse IS NOT NULL AND t.contract_lapse_date IS NULL THEN 'contract_lapse_date' END,
            CASE WHEN t.v_channel IS NOT NULL AND t.distribution_channel IS NULL THEN 'distribution_channel' END,
            CASE WHEN t.v_policies IS NOT NULL AND t.policies_in_force IS NULL THEN 'policies_in_force' END,
            CASE WHEN t.v_lapse IS NOT NULL AND t.lapse_count IS NULL THEN 'lapse_count' END,
            CASE WHEN t.v_premium IS NOT NULL AND t.annual_premium IS NULL THEN 'annual_premium' END,
            CASE WHEN t.v_cost IS NOT NULL AND t.claims_cost IS NULL THEN 'claims_cost' END,
            CASE WHEN t.v_claims IS NOT NULL AND t.claims_count IS NULL THEN 'claims_count' END,
            CASE WHEN t.v_risk IS NOT NULL AND t.risk_type IS NULL THEN 'risk_type' END,
            CASE WHEN t.v_area IS NOT NULL AND t.area IS NULL THEN 'area' END,
            CASE WHEN t.v_second IS NOT NULL AND t.has_second_driver IS NULL THEN 'has_second_driver' END,
            CASE WHEN t.v_registration IS NOT NULL AND t.registration_year IS NULL THEN 'registration_year' END,
            CASE WHEN t.v_power IS NOT NULL AND t.power_hp IS NULL AND NOT t.power_missing THEN 'power_hp' END,
            CASE WHEN t.v_cylinder IS NOT NULL AND t.cylinder_cc IS NULL THEN 'cylinder_cc' END,
            CASE WHEN t.v_value IS NOT NULL AND t.vehicle_value_2019 IS NULL THEN 'vehicle_value_2019' END,
            CASE WHEN t.v_doors IS NOT NULL AND t.doors IS NULL THEN 'doors' END,
            CASE WHEN t.v_fuel IS NOT NULL AND t.fuel_type IS NULL THEN 'fuel_type' END,
            CASE WHEN t.v_length IS NOT NULL AND t.length_m IS NULL THEN 'length_m' END,
            CASE WHEN t.v_weight IS NOT NULL AND t.weight_kg IS NULL THEN 'weight_kg' END
        ),
        x -> x IS NOT NULL
    ) AS parse_error_columns
FROM typed AS t;

-- Rows that cannot become a policy period.
CREATE OR REPLACE TEMP VIEW stg_pp_rejects AS
SELECT
    batch_id,
    landing_file,
    landing_line_number,
    raw_id,
    raw_period_start,
    record_origin,
    rescued_data,
    CASE
        WHEN rescued_data IS NOT NULL THEN 'RESCUED_LINE'
        WHEN contract_id IS NULL THEN 'UNPARSEABLE_ID'
        ELSE 'UNPARSEABLE_PERIOD_START'
    END AS error_reason
FROM stg_pp_typed
WHERE NOT key_ok;

-- One staged version per key: the most recently landed one wins.
CREATE OR REPLACE TEMP VIEW stg_pp AS
SELECT * EXCEPT (version_rank)
FROM (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY contract_id, period_start_date
            ORDER BY landed_at DESC, batch_id DESC, landing_line_number DESC
        ) AS version_rank
    FROM stg_pp_typed
    WHERE key_ok
) AS ranked
WHERE version_rank = 1;
