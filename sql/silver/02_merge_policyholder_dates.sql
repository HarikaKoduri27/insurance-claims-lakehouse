-- Exact birth and licence dates go ONLY to the restricted table, one row per contract
-- (they are constant per contract in the source). A newer landed version replaces an
-- older one; an older or identical version changes nothing (idempotent).

MERGE INTO ${t_policyholder_dates} AS t
USING (
    SELECT
        contract_id,
        birth_date,
        licence_date,
        record_origin,
        batch_id,
        landed_at,
        sha2(to_json(named_struct('b', birth_date, 'l', licence_date)), 256) AS row_hash
    FROM (
        SELECT
            *,
            row_number() OVER (
                PARTITION BY contract_id
                ORDER BY landed_at DESC, batch_id DESC, period_start_date DESC
            ) AS version_rank
        FROM stg_pp
    ) AS ranked
    WHERE version_rank = 1
) AS s
    ON t.contract_id = s.contract_id
WHEN MATCHED
AND s.row_hash <> t.row_hash
AND (s.landed_at > t.landed_at OR (s.landed_at = t.landed_at AND s.batch_id >= t.batch_id))
THEN
    UPDATE
        SET
            t.birth_date = s.birth_date,
            t.licence_date = s.licence_date,
            t.record_origin = s.record_origin,
            t.batch_id = s.batch_id,
            t.landed_at = s.landed_at,
            t.row_hash = s.row_hash,
            t.silver_updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
    contract_id, birth_date, licence_date, record_origin, batch_id, landed_at, row_hash, silver_updated_at
) VALUES (
    s.contract_id, s.birth_date, s.licence_date, s.record_origin, s.batch_id, s.landed_at, s.row_hash,
    current_timestamp()
);
