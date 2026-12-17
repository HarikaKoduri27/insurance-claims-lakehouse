-- Record the Bronze batches merged by this run. Written last: if a run fails before
-- this point, the next run processes the same batches again, and every MERGE above
-- turns the repeat into a no-op.

MERGE INTO ${t_batch_log} AS t
USING (
    SELECT
        batch_id,
        count(*) AS bronze_rows
    FROM stg_pp_raw
    GROUP BY batch_id
) AS s
    ON t.batch_id = s.batch_id
WHEN NOT MATCHED THEN
    INSERT (batch_id, bronze_rows, processed_at)
    VALUES (s.batch_id, s.bronze_rows, current_timestamp());
