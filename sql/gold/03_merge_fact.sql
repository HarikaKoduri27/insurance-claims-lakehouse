-- Full refresh from Silver with MERGE: unchanged rows are not rewritten, so a rerun
-- leaves every row (and gold_updated_at) as it was. Periods gone from Silver are deleted.

MERGE INTO ${t_fact_policy_period} AS t
USING gold_fact_src AS s
    ON t.contract_id = s.contract_id AND t.period_start_date = s.period_start_date
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
