# Bronze layer (step 5)

Code: [`src/claims_lakehouse/bronze/`](../src/claims_lakehouse/bronze). Decisions: DD-017, DD-018.

## What Bronze does

Bronze turns each **landed** file (step 4) into rows of a Delta table, once, and records
where every row came from. It does not clean, type, rename, deduplicate or filter.

```mermaid
flowchart LR
    L[landing/policy_period<br/>part-YYYYMM.csv + _batch.json] --> S{{availableNow stream<br/>+ checkpoint}}
    Q[landing/quarantine/...<br/>quarantine-YYYYMM.csv] --> S
    C[landing/claim_type_sample<br/>part-0000.csv] --> S
    S --> H[handle_microbatch<br/>schema gate · checksum · parse · row-count check]
    H -->|append, txnAppId| B1[(claims.bronze.policy_period_raw)]
    H -->|append, txnAppId| B2[(claims.bronze.policy_period_quarantine)]
    H -->|append, txnAppId| B3[(claims.bronze.claim_type_sample_raw)]
    B1 & B2 & B3 --> R[bronze_reconciliation.json/.csv<br/>recounted from Delta]
```

## Local Delta OSS vs. Databricks Auto Loader

| | Local (implemented, tested in CI) | Databricks (written, **not yet run**) |
|---|---|---|
| Entry point | `python -m claims_lakehouse.bronze` → `ingest.run` | `autoloader.main(spark)` in a job task |
| Stream source | Spark Structured Streaming file source, `readStream.format("binaryFile")` | Auto Loader, `readStream.format("cloudFiles")` with `cloudFiles.format=binaryFile` |
| File discovery | Directory listing of the glob each run | Auto Loader directory listing or file notification; scales to millions of files |
| Progress | Streaming checkpoint at `CHECKPOINT_DIR/stream/<table>` | Auto Loader checkpoint (RocksDB file index) at `CHECKPOINT_DIR/stream/<table>` |
| Trigger | `availableNow` (process what is new, then stop) | `availableNow` |
| Tables | Delta Lake OSS paths: `LAKEHOUSE_DIR/<catalog>/bronze/<table>`, named `claims.bronze.<table>` by convention | Unity Catalog managed tables `claims.bronze.<table>` |
| Engine | PySpark 4.3.0 + delta-spark 4.5.0 (Linux: CI and Docker) | Databricks Runtime / serverless |
| Schema evolution | Our schema gate + Delta `mergeSchema` | Same gate. Auto Loader's own `schemaEvolutionMode` is not used because files are read as binary |
| Per-file logic | `ingest.handle_microbatch` | **the same function** |

Auto Loader is not a live streaming source here either: landing is a replay of
historical files, and both runners only discover files and track progress.

## Bronze schema

`claims.bronze.policy_period_raw` (one row per landed source line):

| Columns | Type | Meaning |
|---|---|---|
| The 30 source columns, original names and order (`ID` … `Weight`) | string | Exact source text |
| `ingested_at` | timestamp (UTC) | When Bronze wrote the row (one value per run) |
| `source_file` | string | Original source file name (`Motor vehicle insurance data.csv`) |
| `batch_id` | string | Landing batch id, `pp-YYYYMM-<sha12 of landed file>` |
| `record_origin` | string | `source`, or `synthetic_fixture` in tests only |
| `landing_file` | string | Landed file path, relative to the landing root |
| `landing_line_number` | int | 1-based line in the landed file (line 1 is the header) |
| `source_sha256` | string | SHA-256 of the original source file |
| `landed_at` | timestamp | When landing wrote the batch |
| `renewal_year`, `renewal_month` | int | Landing partition |
| `_rescued_data` | string | Whole line if its field count did not match the header, else null |

`policy_period_quarantine` has the same layout plus the landing columns
`dq_reason_codes` and `source_line_number` (as strings). `claim_type_sample_raw` has its
4 source columns plus the same audit and lineage columns (renewal columns null).

Leakage-prone and look-ahead columns (`N_claims_history`, `R_Claims_history`,
`Seniority`, `Max_policies`, `Max_products`, `Payment`, `Value_vehicle`) are present in
Bronze **unchanged**. They are excluded from ML features in Silver (DD-007, DD-008,
[data dictionary](data_dictionary.md)).

## Parsing rules (the only "safe parsing" Bronze does)

1. Decode as UTF-8. Landing already rejected non-UTF-8 lines.
2. Split lines on `\r?\n`. Drop the header and the empty string after the final line
   break.
3. Split each line on `;` keeping trailing empty fields. No quoting rules, trimming or casting.
4. If the field count equals the header's, field *i* goes to column *i*. Otherwise all
   source columns are null and the full line goes to `_rescued_data`. The row is kept and
   counted.

**`NA` handling.** The literal two-character string `NA` (in `Length`, `Type_fuel` and
elsewhere) is stored as the string `"NA"`, not null. An empty field (for example
`Date_lapse` when there was no lapse) is stored as `""`, not null. Both conversions to
null happen in Silver, where the rule is written once and tested. Bronze therefore
answers "what exactly did the source say?".

## Incremental and idempotent

| Layer | Protects against |
|---|---|
| Streaming checkpoint (file level) | Re-reading files already processed |
| Bronze checkpoint `CHECKPOINT_DIR/bronze/<table>/state.json`, checked against the `batch_id`s present in the Delta table | A lost or reset streaming checkpoint, a redelivered copy of a batch, or a crash after the Delta commit but before the checkpoint save. Such batches are skipped and recorded as `recovered` |
| Delta `txnAppId=<table>:<batch_id>`, `txnVersion=0` | A repeated commit of the same batch inside Delta itself |
| Conflict check | A *different* `batch_id` for a period already in Bronze (the source changed). The run stops; superseding needs a reviewed step |
| Checksum + row count | A landed file changed after landing, or a parse that does not match landing's row count |
| Origin guard | Mixing `synthetic_fixture` and `source` rows in one table |

Batches that arrive for an earlier period than one already ingested are ingested
normally and flagged `out_of_order: true` with their `arrival_seq` in the checkpoint.

## Schema drift

| Incoming file vs. current table | Result |
|---|---|
| Same columns | Append |
| Extra column(s) | Added as nullable string (`mergeSchema`); older rows read null; logged in `schema_log` with the `batch_id` |
| Missing or renamed column | `SchemaDriftError`, nothing written; needs a reviewed decision |
| Duplicate column names, or a name that clashes with an audit column | `SchemaDriftError` |

## Reconciliation

`LAKEHOUSE_DIR/_control/bronze_reconciliation.json` and `.csv` are recomputed from the
Delta tables after every run (not from the checkpoint):

- per batch: `landed_rows` = `bronze_rows`, `landing_quarantined_rows` = `bronze_quarantine_rows`;
- overall: `source_rows = bronze_rows + bronze_quarantine_rows + landing_rejected_rows`;
- Bronze batches with no landing batch are listed and make the report unbalanced.

Quarantined rows (98 in the real data) are **not** dropped and not mixed into
`policy_period_raw`. They are kept in `policy_period_quarantine` with their reason codes,
so the equation balances and Silver can decide on them explicitly.

## Running

```bash
python -m claims_lakehouse.land          # step 4: land batches
python -m claims_lakehouse.bronze        # step 5: ingest new landed batches into Delta
python -m claims_lakehouse.bronze        # again: ingests nothing, still balanced
```

Spark needs Linux (or Windows with Hadoop `winutils`). Run it in the Docker image or CI.
On a Windows host without Hadoop binaries the Spark tests are skipped and the run
fails with `HADOOP_HOME and hadoop.home.dir are unset` (DD-018).
