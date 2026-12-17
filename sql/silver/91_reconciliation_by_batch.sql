-- Per-batch Bronze -> Silver reconciliation. A Silver row carries the batch_id of the
-- version it holds, so a superseded Bronze row shows up as bronze_rows > silver_rows
-- in its own batch.

WITH bronze AS (
    SELECT
        batch_id,
        count(*) AS bronze_rows
    FROM ${t_bronze_policy_period}
    GROUP BY batch_id
),

silver AS (
    SELECT
        batch_id,
        count(*) AS silver_rows
    FROM ${t_policy_period}
    GROUP BY batch_id
),

errors AS (
    SELECT
        batch_id,
        count(*) AS parse_error_rows
    FROM ${t_parse_errors}
    GROUP BY batch_id
)

SELECT
    b.batch_id,
    b.bronze_rows,
    coalesce(s.silver_rows, 0) AS silver_rows,
    coalesce(e.parse_error_rows, 0) AS parse_error_rows
FROM bronze AS b
LEFT JOIN silver AS s ON b.batch_id = s.batch_id
LEFT JOIN errors AS e ON b.batch_id = e.batch_id
ORDER BY b.batch_id;
