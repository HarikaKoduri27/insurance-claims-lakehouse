-- Gold marts: pivots of the suppressed cells (04_cells.sql). A suppressed value is NULL;
-- ratios are computed only from values that are themselves published. Metric
-- definitions: docs/metric_definitions.md. Money in euros; annual_premium is NOT earned
-- premium.
--   claims_ratio    = claims_cost / annual_premium
--   claim_frequency = claims_count / exposure_years   (claims per exposure-year)
--   claim_severity  = claims_cost / claims_count
--   pure_premium    = claims_cost / exposure_years
-- headline_*       : headline population (excludes lapsed_at_renewal and lapse_before_period)
-- zero_exposure_*  : the two excluded groups together, kept visible (premium and cost)
-- all_*            : headline + zero_exposure; NULL if either part is suppressed

-- Headline and zero-exposure cells side by side, for the monthly and segment marts.
CREATE OR REPLACE TEMP VIEW gold_pair_metrics AS
WITH h AS (
    SELECT * FROM gold_cells
    WHERE mart IN ('portfolio_monthly', 'segment') AND column_group = 'headline'
),

z AS (
    SELECT * FROM gold_cells
    WHERE mart IN ('portfolio_monthly', 'segment') AND column_group = 'zero_exposure'
),

paired AS (
    SELECT
        coalesce(h.mart, z.mart) AS mart,
        coalesce(h.cell_scope, z.cell_scope) AS cell_scope,
        coalesce(h.dim_type, z.dim_type) AS dim_type,
        coalesce(h.cell_key, z.cell_key) AS cell_key,
        coalesce(h.suppressed, FALSE) AS hs,
        h.suppression_reason AS h_reason,
        coalesce(h.contracts, 0) AS h_contracts,
        coalesce(h.periods, 0) AS h_periods,
        coalesce(h.annual_premium, 0) AS h_premium,
        coalesce(h.claims_cost, 0) AS h_cost,
        coalesce(h.claims_count, 0) AS h_claims,
        coalesce(h.exposure_years, 0) AS h_exposure,
        coalesce(z.suppressed, FALSE) AS zs,
        z.suppression_reason AS z_reason,
        coalesce(z.contracts, 0) AS z_contracts,
        coalesce(z.periods, 0) AS z_periods,
        coalesce(z.annual_premium, 0) AS z_premium,
        coalesce(z.claims_cost, 0) AS z_cost,
        coalesce(z.claims_count, 0) AS z_claims
    FROM h
    FULL OUTER JOIN z
        ON
            h.mart = z.mart
            AND h.cell_scope = z.cell_scope
            AND h.dim_type = z.dim_type
            AND h.cell_key = z.cell_key
)

SELECT
    p.mart,
    p.cell_scope,
    p.dim_type,
    p.cell_key,
    p.hs AS headline_suppressed,
    p.h_reason AS headline_suppression_reason,
    CASE WHEN NOT p.hs THEN p.h_contracts END AS headline_contracts,
    CASE WHEN NOT p.hs THEN p.h_periods END AS headline_periods,
    CASE WHEN NOT p.hs THEN p.h_premium END AS headline_annual_premium,
    CASE WHEN NOT p.hs THEN p.h_cost END AS headline_claims_cost,
    CASE WHEN NOT p.hs THEN p.h_claims END AS headline_claims_count,
    CASE WHEN NOT p.hs THEN round(p.h_exposure, 2) END AS headline_exposure_years,
    CASE WHEN NOT p.hs THEN round(cast(p.h_cost AS DOUBLE) / nullif(p.h_premium, 0), 6) END
        AS headline_claims_ratio,
    CASE WHEN NOT p.hs THEN round(p.h_claims / nullif(p.h_exposure, 0), 6) END AS headline_claim_frequency,
    CASE WHEN NOT p.hs THEN round(cast(p.h_cost AS DOUBLE) / nullif(p.h_claims, 0), 2) END
        AS headline_claim_severity,
    CASE WHEN NOT p.hs THEN round(cast(p.h_cost AS DOUBLE) / nullif(p.h_exposure, 0), 2) END
        AS headline_pure_premium,
    p.zs AS zero_exposure_suppressed,
    p.z_reason AS zero_exposure_suppression_reason,
    CASE WHEN NOT p.zs THEN p.z_contracts END AS zero_exposure_contracts,
    CASE WHEN NOT p.zs THEN p.z_periods END AS zero_exposure_periods,
    CASE WHEN NOT p.zs THEN p.z_premium END AS zero_exposure_annual_premium,
    CASE WHEN NOT p.zs THEN p.z_cost END AS zero_exposure_claims_cost,
    CASE WHEN NOT p.zs THEN p.z_claims END AS zero_exposure_claims_count,
    CASE WHEN NOT (p.hs OR p.zs) THEN p.h_periods + p.z_periods END AS all_periods,
    CASE WHEN NOT (p.hs OR p.zs) THEN cast(p.h_premium + p.z_premium AS DECIMAL(18, 2)) END
        AS all_annual_premium,
    CASE WHEN NOT (p.hs OR p.zs) THEN cast(p.h_cost + p.z_cost AS DECIMAL(18, 2)) END AS all_claims_cost,
    CASE WHEN NOT (p.hs OR p.zs) THEN p.h_claims + p.z_claims END AS all_claims_count,
    CASE
        WHEN NOT (p.hs OR p.zs)
            THEN round(cast(p.h_cost + p.z_cost AS DOUBLE) / nullif(p.h_premium + p.z_premium, 0), 6)
    END AS all_claims_ratio
FROM paired AS p;

-- ---------------------------------------------------------------- portfolio by month

CREATE OR REPLACE TEMP VIEW gold_mart_portfolio_monthly_src AS
WITH base AS (
    SELECT
        m.renewal_month_key,
        m.renewal_year,
        m.renewal_month,
        m.maturity,
        p.headline_suppressed,
        p.headline_suppression_reason,
        p.headline_contracts,
        p.headline_periods,
        p.headline_annual_premium,
        p.headline_claims_cost,
        p.headline_claims_count,
        p.headline_exposure_years,
        p.headline_claims_ratio,
        p.headline_claim_frequency,
        p.headline_claim_severity,
        p.headline_pure_premium,
        p.zero_exposure_suppressed,
        p.zero_exposure_suppression_reason,
        p.zero_exposure_contracts,
        p.zero_exposure_periods,
        p.zero_exposure_annual_premium,
        p.zero_exposure_claims_cost,
        p.zero_exposure_claims_count,
        p.all_periods,
        p.all_annual_premium,
        p.all_claims_cost,
        p.all_claims_count,
        p.all_claims_ratio
    FROM gold_pair_metrics AS p
    INNER JOIN ${t_dim_renewal_month} AS m ON p.cell_key = cast(m.renewal_month_key AS STRING)
    WHERE p.mart = 'portfolio_monthly'
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- segments

-- Four segment marts in one table: segment_type = risk_type, area, channel, age_band.
CREATE OR REPLACE TEMP VIEW gold_mart_segment_src AS
WITH base AS (
    SELECT
        p.dim_type AS segment_type,
        p.cell_key AS segment_value,
        p.cell_scope AS maturity,
        p.headline_suppressed,
        p.headline_suppression_reason,
        p.headline_contracts,
        p.headline_periods,
        p.headline_annual_premium,
        p.headline_claims_cost,
        p.headline_claims_count,
        p.headline_exposure_years,
        p.headline_claims_ratio,
        p.headline_claim_frequency,
        p.headline_claim_severity,
        p.headline_pure_premium,
        p.zero_exposure_suppressed,
        p.zero_exposure_suppression_reason,
        p.zero_exposure_contracts,
        p.zero_exposure_periods,
        p.zero_exposure_annual_premium,
        p.zero_exposure_claims_cost,
        p.zero_exposure_claims_count,
        p.all_periods,
        p.all_annual_premium,
        p.all_claims_cost,
        p.all_claims_count,
        p.all_claims_ratio
    FROM gold_pair_metrics AS p
    WHERE p.mart = 'segment'
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- lapse and retention

-- Per renewal month. periods_offered = all periods due to start in the month;
-- not in force = lapsed at renewal or before the period began (zero exposure);
-- retention_rate = periods_in_force / periods_offered;
-- in_period_lapse_rate = periods lapsed during the period / periods in force.
CREATE OR REPLACE TEMP VIEW gold_mart_lapse_retention_src AS
WITH split AS (
    SELECT
        cast(cell_scope AS INT) AS renewal_month_key,
        bool_or(suppressed) AS split_suppressed,
        CASE
            WHEN bool_or(suppression_reason = 'below_min_contracts') THEN 'below_min_contracts'
            WHEN bool_or(suppressed) THEN 'complementary'
        END AS split_reason,
        sum(CASE WHEN cell_key = 'lapsed_in_period' THEN contracts ELSE 0 END) AS lip_contracts,
        sum(CASE WHEN cell_key = 'lapsed_in_period' THEN periods ELSE 0 END) AS lip_periods,
        sum(CASE WHEN cell_key = 'lapsed_in_period' THEN annual_premium ELSE 0 END) AS lip_premium,
        sum(CASE WHEN cell_key = 'in_force_full_period' THEN contracts ELSE 0 END) AS full_contracts,
        sum(CASE WHEN cell_key = 'in_force_full_period' THEN periods ELSE 0 END) AS full_periods
    FROM gold_cells
    WHERE mart = 'lapse_retention'
    GROUP BY cell_scope
),

base AS (
    SELECT
        m.renewal_month_key,
        m.renewal_year,
        m.renewal_month,
        m.maturity,
        m.all_periods AS periods_offered,
        m.zero_exposure_periods AS periods_not_in_force,
        m.zero_exposure_annual_premium AS annual_premium_not_in_force,
        m.headline_periods AS periods_in_force,
        round(m.headline_periods / nullif(m.all_periods, 0), 6) AS retention_rate,
        coalesce(s.split_suppressed, FALSE) AS lapse_split_suppressed,
        s.split_reason AS lapse_split_suppression_reason,
        CASE WHEN NOT coalesce(s.split_suppressed, FALSE) THEN coalesce(s.lip_contracts, 0) END
            AS contracts_lapsed_in_period,
        CASE WHEN NOT coalesce(s.split_suppressed, FALSE) THEN coalesce(s.lip_periods, 0) END
            AS periods_lapsed_in_period,
        CASE
            WHEN NOT coalesce(s.split_suppressed, FALSE)
                THEN cast(coalesce(s.lip_premium, 0) AS DECIMAL(18, 2))
        END AS annual_premium_lapsed_in_period,
        CASE WHEN NOT coalesce(s.split_suppressed, FALSE) THEN coalesce(s.full_contracts, 0) END
            AS contracts_in_force_full_period,
        CASE WHEN NOT coalesce(s.split_suppressed, FALSE) THEN coalesce(s.full_periods, 0) END
            AS periods_in_force_full_period,
        CASE
            WHEN NOT coalesce(s.split_suppressed, FALSE)
                THEN round(s.lip_periods / nullif(s.lip_periods + s.full_periods, 0), 6)
        END AS in_period_lapse_rate
    FROM gold_mart_portfolio_monthly_src AS m
    LEFT JOIN split AS s ON m.renewal_month_key = s.renewal_month_key
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- sensitivity

-- The approved populations (metric_definitions.md), built from the three disjoint
-- exposure components. A population is published only if every component it contains
-- is published, so no difference of two published rows can reveal a suppressed group.
CREATE OR REPLACE TEMP VIEW gold_mart_sensitivity_src AS
WITH components AS (
    SELECT
        cell_scope AS period_scope,
        cell_key AS component,
        suppressed,
        periods,
        annual_premium,
        claims_cost,
        claims_count,
        exposure_years
    FROM gold_cells
    WHERE mart = 'sensitivity'
),

scopes AS (
    SELECT period_scope FROM VALUES ('all'), ('mature') AS s (period_scope)
),

populations AS (
    SELECT
        population,
        population_order,
        excludes,
        includes
    FROM VALUES
        (
            'headline_excl_both', 1, 'lapsed_at_renewal, lapse_before_period', array('at_risk')
        ),
        (
            'excl_lapsed_at_renewal', 2, 'lapsed_at_renewal', array('at_risk', 'lapse_before_period')
        ),
        (
            'excl_lapse_before_period', 3, 'lapse_before_period', array('at_risk', 'lapsed_at_renewal')
        ),
        (
            'all_periods', 4, 'nothing', array('at_risk', 'lapsed_at_renewal', 'lapse_before_period')
        ),
        (
            'only_lapsed_at_renewal', 5, 'everything except lapsed_at_renewal', array('lapsed_at_renewal')
        ),
        (
            'only_lapse_before_period', 6, 'everything except lapse_before_period', array('lapse_before_period')
        ) AS p (population, population_order, excludes, includes)
),

joined AS (
    SELECT
        s.period_scope,
        p.population,
        p.population_order,
        p.excludes,
        c.component,
        coalesce(c.suppressed, FALSE) AS component_suppressed,
        c.periods,
        c.annual_premium,
        c.claims_cost,
        c.claims_count,
        c.exposure_years
    FROM scopes AS s
    CROSS JOIN populations AS p
    LEFT JOIN components AS c
        ON s.period_scope = c.period_scope AND array_contains(p.includes, c.component)
),

totals AS (
    SELECT
        period_scope,
        population,
        population_order,
        excludes,
        bool_or(component_suppressed) AS suppressed,
        array_join(sort_array(collect_set(CASE WHEN component_suppressed THEN component END)), ', ')
            AS suppressed_components,
        coalesce(sum(periods), 0) AS periods,
        coalesce(sum(annual_premium), 0) AS annual_premium,
        coalesce(sum(claims_cost), 0) AS claims_cost,
        coalesce(sum(claims_count), 0) AS claims_count,
        coalesce(sum(exposure_years), 0) AS exposure_years
    FROM joined
    GROUP BY period_scope, population, population_order, excludes
),

base AS (
    SELECT
        period_scope,
        population,
        population_order,
        excludes,
        suppressed,
        CASE WHEN suppressed THEN concat('contains suppressed component: ', suppressed_components) END
            AS suppression_reason,
        CASE WHEN NOT suppressed THEN periods END AS periods,
        CASE WHEN NOT suppressed THEN cast(annual_premium AS DECIMAL(18, 2)) END AS annual_premium,
        CASE WHEN NOT suppressed THEN cast(claims_cost AS DECIMAL(18, 2)) END AS claims_cost,
        CASE WHEN NOT suppressed THEN claims_count END AS claims_count,
        CASE WHEN NOT suppressed THEN round(exposure_years, 2) END AS exposure_years,
        CASE WHEN NOT suppressed THEN round(cast(claims_cost AS DOUBLE) / nullif(annual_premium, 0), 6) END
            AS claims_ratio,
        CASE WHEN NOT suppressed THEN round(claims_count / nullif(exposure_years, 0), 6) END AS claim_frequency,
        CASE WHEN NOT suppressed THEN round(cast(claims_cost AS DOUBLE) / nullif(claims_count, 0), 2) END
            AS claim_severity
    FROM totals
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- claim-type sample

CREATE OR REPLACE TEMP VIEW gold_mart_claim_type_sample_src AS
WITH base AS (
    SELECT
        cell_key AS claim_type,
        TRUE AS is_sample,
        'SAMPLE ONLY: partial claim-type extract published with the dataset; not portfolio totals; '
        || 'never joined to the policy-period fact' AS sample_label,
        suppressed,
        suppression_reason,
        CASE WHEN NOT suppressed THEN contracts END AS contracts,
        CASE WHEN NOT suppressed THEN periods END AS sample_rows,
        CASE WHEN NOT suppressed THEN claims_cost END AS claims_cost_by_type,
        CASE WHEN NOT suppressed THEN round(cast(claims_cost AS DOUBLE) / nullif(periods, 0), 2) END
            AS avg_cost_per_sample_row
    FROM gold_cells
    WHERE mart = 'claim_type_sample'
)

SELECT
    base.*,
    sha2(to_json(struct(base.*)), 256) AS row_hash,
    current_timestamp() AS gold_updated_at
FROM base;

-- ---------------------------------------------------------------- merges

MERGE INTO ${t_mart_portfolio_monthly} AS t
USING gold_mart_portfolio_monthly_src AS s
    ON t.renewal_month_key = s.renewal_month_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_mart_segment} AS t
USING gold_mart_segment_src AS s
    ON t.segment_type = s.segment_type AND t.segment_value = s.segment_value AND t.maturity = s.maturity
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_mart_lapse_retention} AS t
USING gold_mart_lapse_retention_src AS s
    ON t.renewal_month_key = s.renewal_month_key
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_mart_sensitivity} AS t
USING gold_mart_sensitivity_src AS s
    ON t.period_scope = s.period_scope AND t.population = s.population
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

MERGE INTO ${t_mart_claim_type_sample} AS t
USING gold_mart_claim_type_sample_src AS s
    ON t.claim_type = s.claim_type
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
