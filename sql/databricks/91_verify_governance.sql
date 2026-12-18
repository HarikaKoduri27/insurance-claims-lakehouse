-- Governance verification (read-only). Run with the governance runner: ... verify
-- This is CONFIGURATION INSPECTION as the identity that runs it, not proof of what another
-- principal can do (docs/governance.md separates the two). Output never prints a person's
-- name or e-mail: ownership is reported as "owned by the caller", true or false.

-- 1. Objects exist, all owned by the caller.
SELECT
    table_schema,
    count(*) AS n_tables,
    count_if(table_owner = current_user()) AS owned_by_caller
FROM ${catalog}.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'restricted', 'gold')
GROUP BY table_schema
ORDER BY table_schema;

SELECT
    volume_name,
    volume_type,
    volume_owner = current_user() AS owned_by_caller
FROM ${catalog}.information_schema.volumes
WHERE volume_schema = 'landing'
ORDER BY volume_name;

-- 2. Masks in place on both exact-date columns.
SELECT
    table_name,
    column_name,
    mask_name
FROM ${catalog}.information_schema.column_masks
WHERE table_schema = 'restricted'
ORDER BY column_name;

-- 3. The caller's own view of the masked columns: counts only, never values.
SELECT
    ${catalog}.governance.mask_exact_date(DATE '2000-01-01') IS NOT NULL AS caller_is_authorized,
    count(*) AS n_rows,
    count(birth_date) AS n_birth_visible,
    count(licence_date) AS n_licence_visible
FROM ${catalog}.restricted.policyholder_dates;

-- 4. Classification tag on every pipeline table, and no table without a comment.
SELECT
    t.table_schema,
    coalesce(g.tag_value, 'MISSING') AS classification,
    count(*) AS n_tables,
    count_if(t.comment IS NULL OR t.comment = '') AS n_without_comment
FROM ${catalog}.information_schema.tables AS t
LEFT JOIN ${catalog}.information_schema.table_tags AS g
    ON
        t.table_schema = g.schema_name
        AND t.table_name = g.table_name
        AND g.tag_name = 'claims_classification'
WHERE t.table_schema IN ('bronze', 'silver', 'restricted', 'gold')
GROUP BY t.table_schema, coalesce(g.tag_value, 'MISSING')
ORDER BY t.table_schema, classification;

-- 5. Personal-data column tags.
SELECT
    schema_name,
    table_name,
    column_name,
    tag_name,
    tag_value
FROM ${catalog}.information_schema.column_tags
WHERE tag_name IN ('claims_personal_data', 'class.date_of_birth', 'class.age')
ORDER BY schema_name, table_name, column_name, tag_name;

-- 6. Every explicit grant on the project's schemas, tables and Volumes, by principal type.
--    Expected: SELECT on the six published marts and USE SCHEMA on gold, for the analytics
--    principal only. Ownership is not a grant and does not appear here.
SELECT
    grantee,
    table_schema,
    table_name,
    privilege_type
FROM ${catalog}.information_schema.table_privileges
WHERE
    table_schema IN ('bronze', 'silver', 'restricted', 'gold', 'landing', 'governance')
    AND grantee <> current_user()
ORDER BY table_schema, table_name, grantee;

SELECT
    grantee,
    schema_name,
    privilege_type
FROM ${catalog}.information_schema.schema_privileges
WHERE
    schema_name IN ('bronze', 'silver', 'restricted', 'gold', 'landing', 'governance')
    AND grantee <> current_user()
ORDER BY schema_name, grantee;

SELECT
    grantee,
    volume_name,
    privilege_type
FROM ${catalog}.information_schema.volume_privileges
WHERE volume_schema = 'landing' AND grantee <> current_user()
ORDER BY volume_name, grantee;

SELECT
    grantee,
    privilege_type
FROM ${catalog}.information_schema.catalog_privileges
WHERE catalog_name = '${catalog}' AND grantee <> current_user()
ORDER BY grantee;

-- 7. Pipeline data unchanged (expected values: 90_verify_counts.sql).
SELECT
    (SELECT count(*) FROM ${catalog}.bronze.policy_period_raw) AS bronze_rows,
    (SELECT count(*) FROM ${catalog}.bronze.policy_period_quarantine) AS quarantine_rows,
    (SELECT count(*) FROM ${catalog}.silver.policy_period) AS silver_rows,
    (SELECT count(*) FROM ${catalog}.restricted.policyholder_dates) AS restricted_rows,
    (SELECT count(*) FROM ${catalog}.gold.fact_policy_period) AS fact_rows,
    (SELECT sum(annual_premium) FROM ${catalog}.gold.fact_policy_period) AS fact_premium,
    (SELECT sum(claims_cost) FROM ${catalog}.gold.fact_policy_period) AS fact_claims_cost;
