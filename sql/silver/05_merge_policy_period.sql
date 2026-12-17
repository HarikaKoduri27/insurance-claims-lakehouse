-- CDC MERGE on the natural key (contract_id, period_start_date = renewal date).
-- New key: insert. Existing key whose content changed (newer landed version, or a
-- derived attribute changed because an earlier period arrived late): update in place.
-- Identical content: no change, so reruns and replayed batches are no-ops and no key
-- can ever appear twice.

MERGE INTO ${t_policy_period} AS t
USING pp_derived AS s
    ON t.contract_id = s.contract_id AND t.period_start_date = s.period_start_date
WHEN MATCHED AND s.row_hash <> t.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Rows that could not become a policy period are kept, never dropped silently.
MERGE INTO ${t_parse_errors} AS t
USING stg_pp_rejects AS s
    ON
        t.batch_id = s.batch_id
        AND t.landing_file = s.landing_file
        AND t.landing_line_number = s.landing_line_number
WHEN NOT MATCHED THEN INSERT (
    batch_id, landing_file, landing_line_number, raw_id, raw_period_start, error_reason, rescued_data,
    record_origin, silver_updated_at
) VALUES (
    s.batch_id, s.landing_file, s.landing_line_number, s.raw_id, s.raw_period_start, s.error_reason,
    s.rescued_data, s.record_origin, current_timestamp()
);
