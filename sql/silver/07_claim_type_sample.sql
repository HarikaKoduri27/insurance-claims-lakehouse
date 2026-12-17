-- Curated claim-type SAMPLE (DD-013). Exact duplicate rows of the four source columns
-- are collapsed to one row; source_row_count keeps how many source rows it stood for.
-- This table is never joined to the policy-period table: the sample covers only part
-- of the claiming contracts and can only be matched on (ID, cost), which is ambiguous.

CREATE OR REPLACE TEMP VIEW claim_type_sample_new AS
SELECT
    cast(count(*) AS INT) AS source_row_count,
    TRUE AS is_sample,
    CASE WHEN id RLIKE '^[0-9]{1,18}$' THEN cast(id AS BIGINT) END AS contract_id,
    CASE
        WHEN cost_claims_year RLIKE '^[0-9]{1,12}([.][0-9]{1,2})?$' THEN cast(cost_claims_year AS DECIMAL(14, 2))
    END AS claims_cost_year,
    CASE
        WHEN cost_claims_by_type RLIKE '^[0-9]{1,12}([.][0-9]{1,2})?$'
            THEN cast(cost_claims_by_type AS DECIMAL(14, 2))
    END AS claims_cost_by_type,
    nullif(nullif(claims_type, 'NA'), '') AS claim_type,
    max(record_origin) AS record_origin,
    max(batch_id) AS batch_id
FROM ${t_bronze_claim_type_sample}
GROUP BY id, cost_claims_year, cost_claims_by_type, claims_type;

MERGE INTO ${t_claim_type_sample} AS t
USING claim_type_sample_new AS s
    ON
        t.contract_id <=> s.contract_id
        AND t.claims_cost_year <=> s.claims_cost_year
        AND t.claims_cost_by_type <=> s.claims_cost_by_type
        AND t.claim_type <=> s.claim_type
WHEN MATCHED AND (t.source_row_count <> s.source_row_count OR t.batch_id <> s.batch_id) THEN
    UPDATE
        SET
            t.source_row_count = s.source_row_count,
            t.record_origin = s.record_origin,
            t.batch_id = s.batch_id,
            t.silver_updated_at = current_timestamp()
WHEN NOT MATCHED THEN
    INSERT (
        contract_id, claims_cost_year, claims_cost_by_type, claim_type, source_row_count, is_sample,
        record_origin, batch_id, silver_updated_at
    ) VALUES (
        s.contract_id, s.claims_cost_year, s.claims_cost_by_type, s.claim_type, s.source_row_count, s.is_sample,
        s.record_origin, s.batch_id, current_timestamp()
    )
WHEN NOT MATCHED BY SOURCE THEN DELETE;
