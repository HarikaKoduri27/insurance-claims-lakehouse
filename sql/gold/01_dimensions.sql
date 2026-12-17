-- Gold dimensions. Each source view carries a row_hash; the MERGE rewrites a row only
-- when its hash changes and deletes members that no longer exist, so a rerun is a no-op.
-- Unparseable codes map to the 'unknown' member (key -1) instead of being dropped.

-- ---------------------------------------------------------------- static code lists

CREATE OR REPLACE TEMP VIEW gold_dim_area_src AS
WITH base AS (
    SELECT
        area_key,
        area_name,
        area_description
    FROM VALUES
        (0, 'rural', 'Rural area'),
        (1, 'urban', 'Urban area (more than 30,000 inhabitants)'),
        (-1, 'unknown', 'Code not parseable in the source') AS v (area_key, area_name, area_description)
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

CREATE OR REPLACE TEMP VIEW gold_dim_channel_src AS
WITH base AS (
    SELECT
        channel_key,
        channel_name,
        channel_description
    FROM VALUES
        (0, 'agent', 'Agent'),
        (1, 'broker', 'Insurance broker'),
        (-1, 'unknown', 'Code not parseable in the source') AS v (channel_key, channel_name, channel_description)
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

CREATE OR REPLACE TEMP VIEW gold_dim_risk_type_src AS
WITH base AS (
    SELECT
        risk_type_key,
        risk_type_name,
        risk_type_description
    FROM VALUES
        (1, 'motorbike', 'Motorbike'),
        (2, 'van', 'Van'),
        (3, 'passenger_car', 'Passenger car'),
        (4, 'agricultural', 'Agricultural vehicle'),
        (-1, 'unknown', 'Code not parseable in the source') AS v (
        risk_type_key, risk_type_name, risk_type_description
    )
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- renewal month

-- Every calendar month from the first to the last renewal. All periods that start in
-- one month share maturity (a period is mature when it ends by the cut-off).
CREATE OR REPLACE TEMP VIEW gold_dim_renewal_month_src AS
WITH bounds AS (
    SELECT
        trunc(min(period_start_date), 'MM') AS first_month,
        trunc(max(period_start_date), 'MM') AS last_month
    FROM ${t_policy_period}
),

months AS (
    SELECT explode(sequence(first_month, last_month, INTERVAL 1 MONTH)) AS month_start_date
    FROM bounds
    WHERE first_month IS NOT NULL
),

observed AS (
    SELECT
        renewal_year * 100 + renewal_month AS renewal_month_key,
        CASE
            WHEN bool_and(is_mature) THEN 'mature'
            WHEN NOT bool_or(is_mature) THEN 'immature'
            ELSE 'mixed'
        END AS maturity
    FROM ${t_policy_period}
    GROUP BY renewal_year, renewal_month
),

base AS (
    SELECT
        cast(date_format(m.month_start_date, 'yyyyMM') AS INT) AS renewal_month_key,
        year(m.month_start_date) AS renewal_year,
        month(m.month_start_date) AS renewal_month,
        quarter(m.month_start_date) AS renewal_quarter,
        m.month_start_date,
        last_day(m.month_start_date) AS month_end_date,
        coalesce(
            o.maturity,
            CASE
                WHEN add_months(last_day(m.month_start_date), 12) <= DATE '${data_cutoff}' THEN 'mature'
                ELSE 'immature'
            END
        ) AS maturity
    FROM months AS m
    LEFT JOIN observed AS o ON cast(date_format(m.month_start_date, 'yyyyMM') AS INT) = o.renewal_month_key
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- band dimensions

-- Vehicle bands only (privacy-safe). vehicle_value_band is the 2019 valuation: display
-- only, never a model feature (look-ahead, DD-007/ml_plan.md).
CREATE OR REPLACE TEMP VIEW gold_dim_vehicle_band_src AS
WITH bands AS (
    SELECT DISTINCT
        coalesce(vehicle_age_band, 'unknown') AS vehicle_age_band,
        coalesce(power_band, 'unknown') AS power_band,
        coalesce(fuel_type, 'unknown') AS fuel_type,
        coalesce(vehicle_value_band, 'unknown') AS vehicle_value_band
    FROM ${t_policy_period}
),

base AS (
    SELECT
        xxhash64(vehicle_age_band, power_band, fuel_type, vehicle_value_band) AS vehicle_band_key,
        vehicle_age_band,
        power_band,
        fuel_type,
        vehicle_value_band
    FROM bands
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- Driver bands only: no birth or licence date and no whole-year age reaches Gold.
CREATE OR REPLACE TEMP VIEW gold_dim_driver_band_src AS
WITH bands AS (
    SELECT DISTINCT
        coalesce(age_band, 'unknown') AS age_band,
        coalesce(experience_band, 'unknown') AS experience_band
    FROM ${t_policy_period}
),

base AS (
    SELECT
        xxhash64(age_band, experience_band) AS driver_band_key,
        age_band,
        experience_band
    FROM bands
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- contract (SCD2)

CREATE OR REPLACE TEMP VIEW gold_dim_contract_src AS
WITH base AS (
    SELECT
        contract_version_key,
        contract_id,
        version_number,
        effective_from,
        effective_to,
        is_current,
        change_reason,
        periods_in_version,
        gap_days_before,
        annual_premium,
        policies_in_force,
        lapse_count,
        distribution_channel,
        risk_type,
        area,
        has_second_driver,
        record_origin
    FROM ${t_silver_dim_contract}
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- merges

MERGE INTO ${t_dim_area} AS t
USING gold_dim_area_src AS s
    ON t.area_key = s.area_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_channel} AS t
USING gold_dim_channel_src AS s
    ON t.channel_key = s.channel_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_risk_type} AS t
USING gold_dim_risk_type_src AS s
    ON t.risk_type_key = s.risk_type_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_renewal_month} AS t
USING gold_dim_renewal_month_src AS s
    ON t.renewal_month_key = s.renewal_month_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_vehicle_band} AS t
USING gold_dim_vehicle_band_src AS s
    ON t.vehicle_band_key = s.vehicle_band_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_driver_band} AS t
USING gold_dim_driver_band_src AS s
    ON t.driver_band_key = s.driver_band_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_dim_contract} AS t
USING gold_dim_contract_src AS s
    ON t.contract_version_key = s.contract_version_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
