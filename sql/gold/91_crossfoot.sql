-- Cross-foot: for every mart and population, published values + the raw values of the
-- suppressed cells must equal the underlying fact (or sample) population. Suppressed raw
-- values appear only here, in the run's control report, never in a mart.

WITH fact_pop AS (
    SELECT
        CASE WHEN in_headline THEN 'headline' ELSE 'zero_exposure' END AS column_group,
        maturity,
        count(*) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM ${t_fact_policy_period}
    GROUP BY in_headline, maturity
),

fact_group AS (
    SELECT
        column_group,
        sum(periods) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM fact_pop
    GROUP BY column_group
),

fact_scope AS (
    SELECT
        'all' AS period_scope,
        sum(periods) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM fact_pop
    UNION ALL
    SELECT
        'mature' AS period_scope,
        sum(periods) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM fact_pop
    WHERE maturity = 'mature'
),

hidden AS (
    SELECT
        mart,
        column_group,
        cell_scope,
        dim_type,
        sum(periods) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM gold_cells
    WHERE suppressed
    GROUP BY mart, column_group, cell_scope, dim_type
),

hidden_by_group AS (
    SELECT
        mart,
        column_group,
        dim_type,
        sum(periods) AS periods,
        sum(annual_premium) AS annual_premium,
        sum(claims_cost) AS claims_cost,
        sum(claims_count) AS claims_count
    FROM hidden
    GROUP BY mart, column_group, dim_type
),

published AS (
    SELECT
        'mart_portfolio_monthly' AS mart_table,
        'portfolio_monthly' AS mart,
        'renewal_month' AS dim_type,
        'headline' AS column_group,
        coalesce(sum(headline_periods), 0) AS periods,
        coalesce(sum(headline_annual_premium), 0) AS annual_premium,
        coalesce(sum(headline_claims_cost), 0) AS claims_cost,
        coalesce(sum(headline_claims_count), 0) AS claims_count
    FROM ${t_mart_portfolio_monthly}
    UNION ALL
    SELECT
        'mart_portfolio_monthly' AS mart_table,
        'portfolio_monthly' AS mart,
        'renewal_month' AS dim_type,
        'zero_exposure' AS column_group,
        coalesce(sum(zero_exposure_periods), 0) AS periods,
        coalesce(sum(zero_exposure_annual_premium), 0) AS annual_premium,
        coalesce(sum(zero_exposure_claims_cost), 0) AS claims_cost,
        coalesce(sum(zero_exposure_claims_count), 0) AS claims_count
    FROM ${t_mart_portfolio_monthly}
    UNION ALL
    SELECT
        'mart_segment' AS mart_table,
        'segment' AS mart,
        segment_type AS dim_type,
        'headline' AS column_group,
        coalesce(sum(headline_periods), 0) AS periods,
        coalesce(sum(headline_annual_premium), 0) AS annual_premium,
        coalesce(sum(headline_claims_cost), 0) AS claims_cost,
        coalesce(sum(headline_claims_count), 0) AS claims_count
    FROM ${t_mart_segment}
    GROUP BY segment_type
    UNION ALL
    SELECT
        'mart_segment' AS mart_table,
        'segment' AS mart,
        segment_type AS dim_type,
        'zero_exposure' AS column_group,
        coalesce(sum(zero_exposure_periods), 0) AS periods,
        coalesce(sum(zero_exposure_annual_premium), 0) AS annual_premium,
        coalesce(sum(zero_exposure_claims_cost), 0) AS claims_cost,
        coalesce(sum(zero_exposure_claims_count), 0) AS claims_count
    FROM ${t_mart_segment}
    GROUP BY segment_type
),

mart_checks AS (
    SELECT
        p.mart_table,
        concat(p.dim_type, ' / ', p.column_group) AS population,
        p.periods AS published_periods,
        coalesce(h.periods, 0) AS suppressed_periods,
        f.periods AS fact_periods,
        p.annual_premium AS published_annual_premium,
        coalesce(h.annual_premium, 0) AS suppressed_annual_premium,
        f.annual_premium AS fact_annual_premium,
        p.claims_cost AS published_claims_cost,
        coalesce(h.claims_cost, 0) AS suppressed_claims_cost,
        f.claims_cost AS fact_claims_cost
    FROM published AS p
    INNER JOIN fact_group AS f ON p.column_group = f.column_group
    LEFT JOIN hidden_by_group AS h
        ON p.mart = h.mart AND p.column_group = h.column_group AND p.dim_type = h.dim_type
),

lapse_check AS (
    SELECT
        'mart_lapse_retention' AS mart_table,
        'lapse split / at risk' AS population,
        coalesce(sum(m.periods_lapsed_in_period), 0) + coalesce(sum(m.periods_in_force_full_period), 0)
            AS published_periods,
        coalesce((
            SELECT sum(h.periods) FROM hidden AS h
            WHERE h.mart = 'lapse_retention'
        ), 0) AS suppressed_periods,
        (
            SELECT f.periods FROM fact_group AS f
            WHERE f.column_group = 'headline'
        ) AS fact_periods,
        cast(NULL AS DECIMAL(18, 2)) AS published_annual_premium,
        cast(NULL AS DECIMAL(18, 2)) AS suppressed_annual_premium,
        cast(NULL AS DECIMAL(18, 2)) AS fact_annual_premium,
        cast(NULL AS DECIMAL(18, 2)) AS published_claims_cost,
        cast(NULL AS DECIMAL(18, 2)) AS suppressed_claims_cost,
        cast(NULL AS DECIMAL(18, 2)) AS fact_claims_cost
    FROM ${t_mart_lapse_retention} AS m
),

sensitivity_check AS (
    SELECT
        'mart_sensitivity' AS mart_table,
        concat('components / ', s.period_scope) AS population,
        coalesce(sum(s.periods), 0) AS published_periods,
        coalesce(max(h.periods), 0) AS suppressed_periods,
        max(f.periods) AS fact_periods,
        coalesce(sum(s.annual_premium), 0) AS published_annual_premium,
        coalesce(max(h.annual_premium), 0) AS suppressed_annual_premium,
        max(f.annual_premium) AS fact_annual_premium,
        coalesce(sum(s.claims_cost), 0) AS published_claims_cost,
        coalesce(max(h.claims_cost), 0) AS suppressed_claims_cost,
        max(f.claims_cost) AS fact_claims_cost
    FROM ${t_mart_sensitivity} AS s
    INNER JOIN fact_scope AS f ON s.period_scope = f.period_scope
    LEFT JOIN hidden AS h ON h.mart = 'sensitivity' AND s.period_scope = h.cell_scope
    WHERE s.population IN ('headline_excl_both', 'only_lapsed_at_renewal', 'only_lapse_before_period')
    GROUP BY s.period_scope
),

sample_check AS (
    SELECT
        'mart_claim_type_sample' AS mart_table,
        'claim types / sample rows' AS population,
        coalesce(sum(m.sample_rows), 0) AS published_periods,
        coalesce((
            SELECT sum(h.periods) FROM hidden AS h
            WHERE h.mart = 'claim_type_sample'
        ), 0)
            AS suppressed_periods,
        (SELECT count(*) FROM ${t_claim_type_sample} AS s) AS fact_periods,
        cast(NULL AS DECIMAL(18, 2)) AS published_annual_premium,
        cast(NULL AS DECIMAL(18, 2)) AS suppressed_annual_premium,
        cast(NULL AS DECIMAL(18, 2)) AS fact_annual_premium,
        coalesce(sum(m.claims_cost_by_type), 0) AS published_claims_cost,
        coalesce((
            SELECT sum(h.claims_cost) FROM hidden AS h
            WHERE h.mart = 'claim_type_sample'
        ), 0)
            AS suppressed_claims_cost,
        (SELECT sum(s.claims_cost_by_type) FROM ${t_claim_type_sample} AS s) AS fact_claims_cost
    FROM ${t_mart_claim_type_sample} AS m
),

api_check AS (
    SELECT
        'api_segment_metrics' AS mart_table,
        'headline, all rows' AS population,
        coalesce(sum(a.headline_periods), 0) AS published_periods,
        cast(0 AS BIGINT) AS suppressed_periods,
        (
            SELECT coalesce(sum(m.headline_periods), 0) FROM ${t_mart_portfolio_monthly} AS m
        ) + (SELECT coalesce(sum(s.headline_periods), 0) FROM ${t_mart_segment} AS s) AS fact_periods,
        coalesce(sum(a.headline_annual_premium), 0) AS published_annual_premium,
        cast(0 AS DECIMAL(18, 2)) AS suppressed_annual_premium,
        (
            SELECT coalesce(sum(m.headline_annual_premium), 0) FROM ${t_mart_portfolio_monthly} AS m
        ) + (SELECT coalesce(sum(s.headline_annual_premium), 0) FROM ${t_mart_segment} AS s) AS fact_annual_premium,
        coalesce(sum(a.headline_claims_cost), 0) AS published_claims_cost,
        cast(0 AS DECIMAL(18, 2)) AS suppressed_claims_cost,
        (
            SELECT coalesce(sum(m.headline_claims_cost), 0) FROM ${t_mart_portfolio_monthly} AS m
        ) + (SELECT coalesce(sum(s.headline_claims_cost), 0) FROM ${t_mart_segment} AS s) AS fact_claims_cost
    FROM ${t_api_segment_metrics} AS a
),

all_checks AS (
    SELECT * FROM mart_checks
    UNION ALL
    SELECT * FROM lapse_check
    UNION ALL
    SELECT * FROM sensitivity_check
    UNION ALL
    SELECT * FROM sample_check
    UNION ALL
    SELECT * FROM api_check
)

SELECT
    c.*,
    c.published_periods + c.suppressed_periods = c.fact_periods
    AND coalesce(c.published_annual_premium + c.suppressed_annual_premium = c.fact_annual_premium, TRUE)
    AND coalesce(c.published_claims_cost + c.suppressed_claims_cost = c.fact_claims_cost, TRUE) AS totals_tie
FROM all_checks AS c
ORDER BY c.mart_table, c.population;
