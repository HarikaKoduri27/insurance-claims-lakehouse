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

| | Local (implemented; CI on synthetic data, Docker on real data) | Databricks (**run on Free Edition**, 2026-12-18; [evidence](databricks_deployment.md#first-workspace-run-2026-12-18)) |
|---|---|---|
| Entry point | `python -m claims_lakehouse.bronze` → `ingest.run` | `claims-lakehouse-task bronze` (Lakeflow Job task) → `autoloader.main(spark, settings)`; see [deployment](databricks_deployment.md#auto-loader-and-the-unity-catalog-volume) |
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

Quarantined rows (98 at landing in the real data) are **not** dropped and not mixed into
`policy_period_raw`. They are kept in `policy_period_quarantine` with their reason codes,
so the equation balances and Silver can decide on them explicitly.

## Real-data status (step 5): Delta write validated in Docker

Two kinds of evidence are kept separate. **A** checked the inputs without Spark. **B** is
the actual Spark + Delta write of the real data. B passed on 2026-12-16 in the project's
Docker image.

### A. Pre-flight validation on the real landed data (no Spark, no Delta)

Run on 2026-12-16 on the Windows host, against `data/landing/` from step 4. It used
the engine-free Bronze code (`plan.discover_tasks`, `plan.verify_file`,
`plan.schema_gate`) plus Bronze's split rule written in plain Python.

| Check | Result |
|---|---|
| Landed files discovered | 68 (37 policy-period batches, their quarantine files, 1 claim-type sample) |
| SHA-256 of every landed file vs. landing metadata | all match |
| Schema gate (header vs. contract) | passed for all 3 tables, no drift |
| Lines per batch vs. landing metadata | all match |
| Lines expected in `policy_period_raw` | 105,457 |
| Lines expected in `policy_period_quarantine` | 98 (January 2018: 24) |
| Rejected at landing | 0 |
| Equation (expected) | 105,555 = 105,457 + 98 + 0 |
| Lines whose field count differs from the header (would go to `_rescued_data`) | 0 |
| Literal `NA` values that Bronze will keep as `"NA"` | `Length` 10,329; `Type_fuel` 1,764 |
| Empty values that Bronze will keep as `""` | `Date_lapse` 70,408 |
| Lines expected in `claim_type_sample_raw` | 7,366 (132 duplicates kept) |

This showed that the inputs were intact and the numbers *should* reconcile. It did not
show that Spark parsed them or that Delta committed them: that is B.

### B. Spark + Delta ingestion of the real data (passed)

**Where:** the `claims-lakehouse` Docker image (Python 3.12, Java 17, PySpark 4.3.0,
delta-spark 4.5.0, `REQUIRE_SPARK=1`), on the development host, on 2026-12-16. The
git-ignored `data/` folder was mounted into the container and was not copied into the image.

**Command and result:**

```
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -m realdata
.......                                                                  [100%]
7 passed, 75 deselected, 1 warning in 339.58s (0:05:39)
```

There are 7 real-data tests: 4 in `test_landing_realdata.py` and 3 in
`test_bronze_realdata.py`. The test lands the verified source into a temporary
directory, then runs Bronze twice. The warning is PySpark's notice that pandas 3 is not
fully supported, and no test depends on it.

**Reconciliation, recounted from the Delta tables after the first run:**

| Check | Result |
|---|---|
| Rows in `claims.bronze.policy_period_raw` | **105,457**, matching the 105,457 landed |
| Rows in `claims.bronze.policy_period_quarantine` | **98**, matching the 98 quarantined at landing (January 2018: 24) |
| Rejected at landing | **0** |
| Equation | 105,555 = 105,457 + 98 + 0, **balanced** |
| Batches | **37** landed, 37 in Bronze, every batch balanced, none in Bronze without a landing batch |
| Rows in `_rescued_data` (field-count mismatch) | 0 |
| Rows in `claims.bronze.claim_type_sample_raw` | 7,366, matching the 7,366 landed |
| Files ingested by the first run | 37 policy-period batches, 30 quarantine files, 1 sample file |
| **Second run (idempotent rerun)** | The streaming checkpoints offered no files, nothing was ingested, and the reconciliation was identical |

**Duplicates in the claim-type sample.** The 132 exact duplicate rows in the source
sample are **kept** in `claim_type_sample_raw`, because Bronze stores what the source
delivered. Deduplication is reserved for Silver, with the rule documented there (DD-013,
DD-016).

**Evidence file.** The test writes `data/evidence/bronze_reconciliation_realdata.json`
(per-batch counts, statuses, table names; no records). It stays in the git-ignored
`data/` folder and is not committed.

### Reproducing B

**With Docker Desktop** (PowerShell, from the repository root; `data/` is mounted into
the container, never copied into the image):

```powershell
docker build -t claims-lakehouse .
docker run --rm claims-lakehouse pytest -q -rs
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -m realdata
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse python -m claims_lakehouse.bronze
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse python -m claims_lakehouse.bronze
```

1. Build the image.
2. Run the full suite. With `REQUIRE_SPARK=1` set in the image, the Spark tests must run.
3. Run the real-data landing and Bronze tests in a temporary directory. They write
   `data/evidence/bronze_reconciliation_realdata.json`.
4. Optional: ingest into `data/lakehouse/` and print the reconciliation.
5. Repeat step 4: it must ingest nothing and stay balanced.

**With a Linux Spark environment** (e.g. Ubuntu 24.04 in WSL; Python 3.11+ and Java 17):

```bash
sudo apt-get update && sudo apt-get install -y python3-venv openjdk-17-jre-headless
git clone https://github.com/HarikaKoduri27/insurance-claims-lakehouse.git
cd insurance-claims-lakehouse
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[spark,dev]"
python scripts/download_data.py
REQUIRE_SPARK=1 pytest -q -rs
REQUIRE_SPARK=1 pytest -q -rs -m realdata
```

`download_data.py` verifies the pinned SHA-256 hashes and row counts. Raw data stays in
the git-ignored `data/` folder.

**Pass criteria:** `test_bronze_realdata.py` passes 3 of 3: 105,457 / 98 / 0 / 37
batches / 7,366, every batch balanced, and the rerun ingests nothing. Met on 2026-12-16,
see B above.

## Running

```bash
python -m claims_lakehouse.land          # step 4: land batches
python -m claims_lakehouse.bronze        # step 5: ingest new landed batches into Delta
python -m claims_lakehouse.bronze        # again: ingests nothing, still balanced
```

Spark needs Linux (or Windows with Hadoop `winutils`). Run it in the Docker image or CI.
On a Windows host without Hadoop binaries the Spark tests are skipped and the run
fails with `HADOOP_HOME and hadoop.home.dir are unset` (DD-018).
