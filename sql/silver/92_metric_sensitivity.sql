-- Totals for the metric sensitivities (metric_definitions.md). Nothing is deleted:
-- each population is a filter over silver.policy_period, so premium and claim cost of
-- excluded periods stay recorded and visible in the "only_*" rows.
--   headline_excl_both       excludes lapsed_at_renewal and lapse_before_period
--   excl_lapsed_at_renewal   excludes lapsed_at_renewal only
--   excl_lapse_before_period excludes lapse_before_period only
--   all_periods              excludes nothing
-- Scope "mature" keeps only periods ended by the cut-off (is_mature).

WITH populations AS (
    SELECT
        population,
        sort_order
    FROM VALUES
        ('headline_excl_both', 1),
        ('excl_lapsed_at_renewal', 2),
        ('excl_lapse_before_period', 3),
        ('all_periods', 4),
        ('only_lapsed_at_renewal', 5),
        ('only_lapse_before_period', 6) AS p (population, sort_order)
),

scopes AS (
    SELECT scope
    FROM VALUES ('all'), ('mature') AS s (scope)
),

selected AS (
    SELECT
        s.scope,
        p.population,
        p.sort_order,
        pp.contract_id,
        pp.annual_premium,
        pp.claims_cost,
        pp.claims_count,
        pp.exposure_years
    FROM ${t_policy_period} AS pp
    CROSS JOIN populations AS p
    CROSS JOIN scopes AS s
    WHERE
        (s.scope = 'all' OR pp.is_mature)
        AND CASE p.population
            WHEN 'headline_excl_both' THEN NOT (pp.lapsed_at_renewal OR pp.lapse_before_period)
            WHEN 'excl_lapsed_at_renewal' THEN NOT pp.lapsed_at_renewal
            WHEN 'excl_lapse_before_period' THEN NOT pp.lapse_before_period
            WHEN 'all_periods' THEN TRUE
            WHEN 'only_lapsed_at_renewal' THEN pp.lapsed_at_renewal
            WHEN 'only_lapse_before_period' THEN pp.lapse_before_period
        END
)

SELECT
    scope,
    population,
    count(*) AS periods,
    count(DISTINCT contract_id) AS contracts,
    sum(annual_premium) AS annual_premium,
    sum(claims_cost) AS claims_cost,
    sum(claims_count) AS claims_count,
    round(sum(exposure_years), 2) AS exposure_years,
    round(sum(claims_cost) / nullif(sum(annual_premium), 0), 4) AS claims_ratio,
    round(sum(claims_count) / nullif(sum(exposure_years), 0), 4) AS claims_frequency
FROM selected
GROUP BY scope, population, sort_order
ORDER BY scope, sort_order;
