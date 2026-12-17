-- Published cells and disclosure control (docs/gold.md#suppression).
--
-- Every number a mart publishes is an aggregate over one "cell". Each fact row is
-- expanded into the cells it belongs to, the cells are aggregated once, and suppression
-- is decided once, here, for all marts:
--   * primary: a cell with fewer than ${min_contracts} distinct contracts is suppressed;
--   * complementary: cells of one partition add up to a total that can be known
--     elsewhere, so if a partition has any primary cell, the smallest further cells are
--     suppressed until at least two cells are hidden and the hidden cells hold at least
--     ${min_contracts} contracts together.
-- The runner then audits every published and suppressed cell with linear algebra over
-- the "atoms" below before any mart is written (src/claims_lakehouse/gold/disclosure.py).

-- Fact rows with their band and code labels (star joins) and their atom: the finest
-- combination of everything any mart groups by.
CREATE OR REPLACE TEMP VIEW gold_fact_labelled AS
SELECT
    f.contract_id,
    f.annual_premium,
    f.claims_cost,
    f.claims_count,
    f.exposure_years,
    f.is_mature,
    f.maturity,
    f.lapse_outcome,
    f.in_headline,
    f.renewal_month_key,
    r.risk_type_name,
    a.area_name,
    ch.channel_name,
    d.age_band,
    xxhash64(
        'policy', f.renewal_month_key, f.risk_type_key, f.area_key, f.channel_key, d.age_band, f.lapse_outcome
    ) AS atom_id
FROM ${t_fact_policy_period} AS f
INNER JOIN ${t_dim_risk_type} AS r ON f.risk_type_key = r.risk_type_key
INNER JOIN ${t_dim_area} AS a ON f.area_key = a.area_key
INNER JOIN ${t_dim_channel} AS ch ON f.channel_key = ch.channel_key
INNER JOIN ${t_dim_driver_band} AS d ON f.driver_band_key = d.driver_band_key;

-- One row per (fact row, cell it contributes to).
--   portfolio_monthly  headline | zero_exposure  x  renewal month (cell_scope = maturity)
--   segment            headline | zero_exposure  x  risk type, area, channel, age band
--   lapse_retention    split of the at-risk periods of one month (cell_scope = month)
--   sensitivity        exposure component (at_risk, lapsed_at_renewal, lapse_before_period)
--                      for cell_scope 'all' and 'mature'
--   claim_type_sample  SAMPLE ONLY, from silver.claim_type_sample (its own atoms)
CREATE OR REPLACE TEMP VIEW gold_cell_rows AS
WITH exploded AS (
    SELECT
        l.contract_id,
        l.annual_premium,
        l.claims_cost,
        l.claims_count,
        l.exposure_years,
        l.atom_id,
        l.is_mature,
        explode(
            filter(
                array(
                    named_struct(
                        'mart', 'portfolio_monthly',
                        'column_group', CASE WHEN l.in_headline THEN 'headline' ELSE 'zero_exposure' END,
                        'cell_scope', l.maturity,
                        'dim_type', 'renewal_month',
                        'cell_key', cast(l.renewal_month_key AS STRING)
                    ),
                    named_struct(
                        'mart', 'segment',
                        'column_group', CASE WHEN l.in_headline THEN 'headline' ELSE 'zero_exposure' END,
                        'cell_scope', l.maturity,
                        'dim_type', 'risk_type',
                        'cell_key', l.risk_type_name
                    ),
                    named_struct(
                        'mart', 'segment',
                        'column_group', CASE WHEN l.in_headline THEN 'headline' ELSE 'zero_exposure' END,
                        'cell_scope', l.maturity,
                        'dim_type', 'area',
                        'cell_key', l.area_name
                    ),
                    named_struct(
                        'mart', 'segment',
                        'column_group', CASE WHEN l.in_headline THEN 'headline' ELSE 'zero_exposure' END,
                        'cell_scope', l.maturity,
                        'dim_type', 'channel',
                        'cell_key', l.channel_name
                    ),
                    named_struct(
                        'mart', 'segment',
                        'column_group', CASE WHEN l.in_headline THEN 'headline' ELSE 'zero_exposure' END,
                        'cell_scope', l.maturity,
                        'dim_type', 'age_band',
                        'cell_key', l.age_band
                    ),
                    CASE
                        WHEN l.in_headline
                            THEN named_struct(
                                'mart', 'lapse_retention',
                                'column_group', 'at_risk_split',
                                'cell_scope', cast(l.renewal_month_key AS STRING),
                                'dim_type', 'lapse_outcome',
                                'cell_key', l.lapse_outcome
                            )
                    END,
                    named_struct(
                        'mart', 'sensitivity',
                        'column_group', 'components',
                        'cell_scope', 'all',
                        'dim_type', 'exposure_component',
                        'cell_key', CASE WHEN l.in_headline THEN 'at_risk' ELSE l.lapse_outcome END
                    ),
                    CASE
                        WHEN l.is_mature
                            THEN named_struct(
                                'mart', 'sensitivity',
                                'column_group', 'components',
                                'cell_scope', 'mature',
                                'dim_type', 'exposure_component',
                                'cell_key', CASE WHEN l.in_headline THEN 'at_risk' ELSE l.lapse_outcome END
                            )
                    END
                ),
                x -> x IS NOT NULL
            )
        ) AS cell
    FROM gold_fact_labelled AS l
)

SELECT
    e.contract_id,
    cast(1 AS BIGINT) AS n_periods,
    e.annual_premium,
    e.claims_cost,
    e.claims_count,
    e.exposure_years,
    e.atom_id,
    'policy' AS atom_domain,
    e.is_mature AS atom_is_mature,
    e.cell.*
FROM exploded AS e
UNION ALL
SELECT
    s.contract_id,
    cast(1 AS BIGINT) AS n_periods,
    cast(NULL AS DECIMAL(12, 2)) AS annual_premium,
    s.claims_cost_by_type AS claims_cost,
    cast(NULL AS INT) AS claims_count,
    cast(NULL AS DOUBLE) AS exposure_years,
    xxhash64('sample', coalesce(s.claim_type, 'unknown')) AS atom_id,
    'sample' AS atom_domain,
    FALSE AS atom_is_mature,
    'claim_type_sample' AS mart,
    'sample' AS column_group,
    'all' AS cell_scope,
    'claim_type' AS dim_type,
    coalesce(s.claim_type, 'unknown') AS cell_key
FROM ${t_claim_type_sample} AS s;

CREATE OR REPLACE TEMP VIEW gold_cells_raw AS
SELECT
    mart,
    column_group,
    cell_scope,
    dim_type,
    cell_key,
    concat_ws('|', mart, column_group, cell_scope, dim_type, cell_key) AS cell_id,
    concat_ws('|', mart, column_group, cell_scope, dim_type) AS partition_id,
    count(DISTINCT contract_id) AS contracts,
    sum(n_periods) AS periods,
    cast(sum(annual_premium) AS DECIMAL(18, 2)) AS annual_premium,
    cast(sum(claims_cost) AS DECIMAL(18, 2)) AS claims_cost,
    cast(sum(claims_count) AS BIGINT) AS claims_count,
    sum(exposure_years) AS exposure_years
FROM gold_cell_rows
GROUP BY mart, column_group, cell_scope, dim_type, cell_key;

CREATE OR REPLACE TEMP VIEW gold_cells AS
WITH ranked AS (
    SELECT
        c.*,
        c.contracts < ${min_contracts} AS below_min_contracts,
        sum(CASE WHEN c.contracts < ${min_contracts} THEN 1 ELSE 0 END) OVER (
            PARTITION BY c.partition_id
        ) AS partition_primary_cells,
        row_number() OVER (
            PARTITION BY c.partition_id
            ORDER BY c.contracts, c.cell_key
        ) AS size_rank,
        coalesce(
            sum(c.contracts) OVER (
                PARTITION BY c.partition_id
                ORDER BY c.contracts, c.cell_key
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ),
            0
        ) AS smaller_cells_contracts
    FROM gold_cells_raw AS c
)

SELECT
    r.*,
    r.below_min_contracts
    OR (
        r.partition_primary_cells > 0
        AND (
            r.size_rank <= greatest(2, r.partition_primary_cells)
            OR r.smaller_cells_contracts < ${min_contracts}
        )
    ) AS suppressed,
    CASE
        WHEN r.below_min_contracts THEN 'below_min_contracts'
        WHEN
            r.partition_primary_cells > 0
            AND (
                r.size_rank <= greatest(2, r.partition_primary_cells)
                OR r.smaller_cells_contracts < ${min_contracts}
            )
            THEN 'complementary'
    END AS suppression_reason
FROM ranked AS r;

-- For the audit: which atoms make up each cell, and how many distinct contracts the
-- suppressed cells of each partition hold together.
CREATE OR REPLACE TEMP VIEW gold_cell_members AS
SELECT DISTINCT
    concat_ws('|', mart, column_group, cell_scope, dim_type, cell_key) AS cell_id,
    atom_id,
    atom_domain,
    atom_is_mature
FROM gold_cell_rows;

CREATE OR REPLACE TEMP VIEW gold_suppressed_partitions AS
SELECT
    c.partition_id,
    count(DISTINCT c.cell_id) AS suppressed_cells,
    count(DISTINCT r.contract_id) AS suppressed_contracts
FROM gold_cells AS c
INNER JOIN gold_cell_rows AS r
    ON c.cell_id = concat_ws('|', r.mart, r.column_group, r.cell_scope, r.dim_type, r.cell_key)
WHERE c.suppressed
GROUP BY c.partition_id;
