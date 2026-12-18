-- Databricks verification queries, run by hand in the SQL editor after a job run.
-- STATUS: run after the 2026-12-18 workspace runs; every value matched.
--
-- Expected values are those of the validated local Docker run on the same landed files
-- (docs/reconciliation.md). A Databricks run is correct only if every row below matches.
-- Catalog: 'workspace'; replace it if you used another catalog.

SELECT
    'bronze.policy_period_raw' AS layer_table,
    105457 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.bronze.policy_period_raw
UNION ALL
SELECT
    'bronze.policy_period_quarantine' AS layer_table,
    98 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.bronze.policy_period_quarantine
UNION ALL
SELECT
    'silver.policy_period' AS layer_table,
    105457 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.silver.policy_period
UNION ALL
SELECT
    'silver.dim_contract_scd2' AS layer_table,
    102439 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.silver.dim_contract_scd2
UNION ALL
SELECT
    'restricted.policyholder_dates' AS layer_table,
    53450 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.restricted.policyholder_dates
UNION ALL
SELECT
    'gold.fact_policy_period' AS layer_table,
    105457 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.gold.fact_policy_period
UNION ALL
SELECT
    'gold.mart_portfolio_monthly' AS layer_table,
    37 AS expected_rows,
    count(*) AS actual_rows
FROM workspace.gold.mart_portfolio_monthly;

-- Money totals must match Silver and the source to the cent.
SELECT
    sum(annual_premium) AS fact_annual_premium,
    sum(claims_cost) AS fact_claims_cost,
    sum(claims_count) AS fact_claims_count,
    sum(CASE WHEN exposure_years = 0 THEN 1 ELSE 0 END) AS zero_exposure_rows
FROM workspace.gold.fact_policy_period;
-- expected: 33318874.23 | 16186963.79 | 41610 | 14835

-- Every record is from the real source; no synthetic fixture rows (record_origin guard).
SELECT
    record_origin,
    count(*) AS n_rows
FROM workspace.bronze.policy_period_raw
GROUP BY record_origin;
