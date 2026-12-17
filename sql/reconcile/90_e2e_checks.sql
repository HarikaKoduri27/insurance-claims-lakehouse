-- End-to-end aggregate checks across Bronze, Silver and Gold (step 8).
-- One row of counts and totals; no record-level output.
--   * Bronze money totals, cast from the raw strings, to tie landing to Silver;
--   * SCD2 integrity: overlapping versions, current versions, one version per fact row;
--   * leakage: prior_* features recomputed independently with a self-join
--     (strictly earlier periods only) and compared with the Silver window values.

CREATE OR REPLACE TEMPORARY VIEW e2e_prior_recomputed AS
SELECT
    a.contract_id,
    a.period_start_date,
    count(b.contract_id) AS n_prior,
    coalesce(sum(b.claims_count), 0) AS prior_claims,
    coalesce(sum(b.claims_cost), 0) AS prior_cost
FROM ${t_policy_period} AS a
LEFT JOIN ${t_policy_period} AS b
    ON
        a.contract_id = b.contract_id
        AND a.period_start_date > b.period_start_date
GROUP BY a.contract_id, a.period_start_date;

CREATE OR REPLACE TEMPORARY VIEW e2e_fact_versions AS
SELECT
    f.contract_id,
    f.period_start_date,
    f.contract_version_key,
    count(d.contract_version_key) AS matching_versions,
    max(d.contract_version_key) AS matched_key
FROM ${t_fact_policy_period} AS f
LEFT JOIN ${t_silver_dim_contract} AS d
    ON
        f.contract_id = d.contract_id
        AND f.period_start_date >= d.effective_from
        AND f.period_start_date < d.effective_to
GROUP BY f.contract_id, f.period_start_date, f.contract_version_key;

SELECT
    (SELECT count(*) FROM ${t_bronze_policy_period}) AS bronze_rows,
    (
        SELECT coalesce(sum(try_cast(nullif(premium, 'NA') AS DECIMAL(18, 2))), 0)
        FROM ${t_bronze_policy_period}
    ) AS bronze_premium,
    (
        SELECT coalesce(sum(try_cast(nullif(cost_claims_year, 'NA') AS DECIMAL(18, 2))), 0)
        FROM ${t_bronze_policy_period}
    ) AS bronze_claims_cost,
    (
        SELECT count(*) FROM ${t_bronze_policy_period}
        WHERE
            try_cast(nullif(premium, 'NA') AS DECIMAL(18, 2)) IS NULL
            OR try_cast(nullif(cost_claims_year, 'NA') AS DECIMAL(18, 2)) IS NULL
    ) AS bronze_money_unparsed_rows,
    (SELECT count(*) FROM ${t_bronze_quarantine}) AS bronze_quarantine_rows,
    (
        SELECT coalesce(sum(try_cast(nullif(premium, 'NA') AS DECIMAL(18, 2))), 0)
        FROM ${t_bronze_quarantine}
    ) AS bronze_quarantine_premium,
    (
        SELECT coalesce(sum(try_cast(nullif(cost_claims_year, 'NA') AS DECIMAL(18, 2))), 0)
        FROM ${t_bronze_quarantine}
    ) AS bronze_quarantine_claims_cost,
    (SELECT count(*) FROM ${t_bronze_claim_type_sample}) AS bronze_sample_rows,
    (
        SELECT coalesce(sum(try_cast(nullif(cost_claims_by_type, 'NA') AS DECIMAL(18, 2))), 0)
        FROM ${t_bronze_claim_type_sample}
    ) AS bronze_sample_cost_by_type,
    (
        SELECT count(*)
        FROM ${t_silver_dim_contract} AS v1
        INNER JOIN ${t_silver_dim_contract} AS v2
            ON
                v1.contract_id = v2.contract_id
                AND v1.contract_version_key < v2.contract_version_key
                AND v1.effective_from < v2.effective_to
                AND v1.effective_to > v2.effective_from
    ) AS scd2_overlapping_version_pairs,
    (SELECT count(*) FROM ${t_silver_dim_contract}) AS scd2_versions,
    (SELECT count(DISTINCT contract_id) FROM ${t_silver_dim_contract}) AS scd2_contracts,
    (
        SELECT count(*) FROM ${t_silver_dim_contract}
        WHERE is_current
    ) AS scd2_current_versions,
    (
        SELECT count(*) FROM (
            SELECT contract_id
            FROM ${t_silver_dim_contract}
            GROUP BY contract_id
            HAVING count_if(is_current) <> 1
        ) AS c
    ) AS scd2_contracts_without_exactly_one_current,
    (
        SELECT count(*) FROM ${t_silver_dim_contract}
        WHERE effective_from >= effective_to
    ) AS scd2_empty_or_inverted_ranges,
    (SELECT count(*) FROM e2e_fact_versions) AS fact_rows_checked,
    (
        SELECT count(*) FROM e2e_fact_versions
        WHERE matching_versions <> 1
    ) AS fact_rows_without_exactly_one_version,
    (
        SELECT count(*) FROM e2e_fact_versions
        WHERE matching_versions = 1 AND contract_version_key <> matched_key
    ) AS fact_rows_with_wrong_version,
    (SELECT count(*) FROM e2e_prior_recomputed) AS leakage_rows_checked,
    (
        SELECT count(*)
        FROM ${t_policy_period} AS p
        INNER JOIN e2e_prior_recomputed AS r
            ON
                p.contract_id = r.contract_id
                AND p.period_start_date = r.period_start_date
        WHERE
            p.prior_periods_observed <> r.n_prior
            OR p.prior_claims_count <> r.prior_claims
            OR p.prior_claims_cost <> r.prior_cost
    ) AS leakage_prior_feature_mismatches,
    (
        SELECT count(*) FROM ${t_policy_period}
        WHERE
            period_seq = 1
            AND (prior_periods_observed <> 0 OR prior_claims_count <> 0 OR prior_claims_cost <> 0)
    ) AS leakage_first_period_nonzero_prior;
