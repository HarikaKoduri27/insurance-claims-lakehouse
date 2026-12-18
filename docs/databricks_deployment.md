# Databricks deployment (Free Edition)

> **Deployment status: NOT YET RUN — awaiting workspace access and the owner's explicit approval.**
>
> Everything on this page is **prepared**, not proven. No bundle has been validated against a
> workspace, deployed or run; no Auto Loader stream, Unity Catalog object or Volume has been
> created; no data has been uploaded. All results in this repository come from local runs
> (CI on synthetic data, Docker on the real data: [test validation](test_validation.md)).

## Contents

1. [What is prepared](#what-is-prepared)
2. [Local versus Databricks](#local-versus-databricks)
3. [Free Edition compatibility](#free-edition-compatibility)
4. [Layout on Databricks: Volumes, tables, job](#layout-on-databricks-volumes-tables-job)
5. [Auto Loader and the Unity Catalog Volume](#auto-loader-and-the-unity-catalog-volume)
6. [Controls that carry over unchanged](#controls-that-carry-over-unchanged)
7. [ML on Databricks: not included yet](#ml-on-databricks-not-included-yet)
8. [Open risks to check on the first run](#open-risks-to-check-on-the-first-run)
9. [Runbook: what you do by hand](#runbook-what-you-do-by-hand)
10. [Troubleshooting](#troubleshooting)
11. [What was validated locally, and what was not](#what-was-validated-locally-and-what-was-not)
12. [Sources](#sources)

## What is prepared

| File | Purpose |
|---|---|
| [`databricks.yml`](../databricks.yml) | Bundle: name, wheel artifact, sync rules, variables, the `free` target (development mode) |
| [`resources/claims_pipeline.job.yml`](../resources/claims_pipeline.job.yml) | Lakeflow Job `claims-lakehouse-pipeline`: five tasks, job parameters, serverless environment |
| [`src/claims_lakehouse/databricks/tasks.py`](../src/claims_lakehouse/databricks/tasks.py) | Console script `claims-lakehouse-task <stage>`, the entry point of every task |
| [`sql/databricks/00_setup_objects.sql`](../sql/databricks/00_setup_objects.sql) | Creates the five schemas and two Volumes, by hand, once |
| [`sql/databricks/90_verify_counts.sql`](../sql/databricks/90_verify_counts.sql) | Row counts and money totals to compare after a run |
| [`tests/test_databricks_bundle.py`](../tests/test_databricks_bundle.py) | Offline checks of the YAML, wiring, names and entry point (runs in CI) |
| [`src/claims_lakehouse/bronze/autoloader.py`](../src/claims_lakehouse/bronze/autoloader.py) | Auto Loader Bronze runner (written in step 5, unchanged) |

Nothing else in the pipeline changed. Bronze, Silver and Gold run the same code and SQL that
pass locally.

## Local versus Databricks

The two sides share code but no settings, so neither can pick up the other's paths.

| | Local (implemented and tested) | Databricks (prepared, not yet run) |
|---|---|---|
| Settings | `.env` / environment variables, read by `Settings.from_env()` | Job parameters only, passed as task arguments; `.env` is never read (`tasks.settings_from_args`, tested) |
| Run target | `RUN_TARGET=local` | `RUN_TARGET=databricks` (set by the task) |
| Orchestration | `python -m claims_lakehouse.<stage>`, by hand or from tests | Lakeflow Job, one task per stage |
| Engine | PySpark 4.3.0 + delta-spark 4.5.0 in Docker / CI | Serverless compute, environment version 5 |
| Landed files | `data/landing/` | Volume `/Volumes/workspace/landing/raw_files/` |
| Checkpoints and stage reports | `data/lakehouse/_checkpoints/`, `data/lakehouse/_control/` | Volume `/Volumes/workspace/landing/pipeline_state/{checkpoints,lakehouse/_control}/` |
| Tables | Delta paths `data/lakehouse/<catalog>/<schema>/<table>` | Unity Catalog managed tables `workspace.<schema>.<table>` |
| Bronze stream source | `readStream.format("binaryFile")` | Auto Loader `readStream.format("cloudFiles")`, `cloudFiles.format=binaryFile` |
| SQL files | `sql/` in the checkout | `sql/` synced by the bundle to `${workspace.file_path}/sql` (`SQL_DIR`) |
| ML | `python -m claims_lakehouse.ml`, local MLflow (SQLite) | **Not included** ([why](#ml-on-databricks-not-included-yet)) |
| End-to-end evidence (step 8) | `python -m claims_lakehouse.reconcile build` (two rebuilds from raw) | Not ported; the job's `verify` task runs the per-stage and cross-layer checks |

## Free Edition compatibility

Checked against the official Databricks documentation on 2026-12-18 ([sources](#sources)).
Free Edition may change; recheck the limitations page before deploying.

| Need of this project | Free Edition | Effect on this project |
|---|---|---|
| Compute | Serverless only; "custom compute configurations are not supported" | The job has no cluster definitions; every task uses a serverless environment |
| Concurrent job tasks | At most 5 per account | The job runs one task at a time (strict chain) |
| Job task type | Python wheel tasks are supported on serverless; need an `environment_key` | Every task is a `python_wheel_task` with `environment_key: claims_env` |
| Python packages | Serverless environment with `dependencies` (requirements format; wheels allowed); do not install PySpark | The wheel depends on `requests`, `pandas`, `pyarrow`, `openpyxl` only; PySpark and delta-spark are optional extras, not installed there |
| Spark APIs | Spark Connect only; no RDD APIs; most Spark properties cannot be set; no Spark UI | The Databricks code path sets no Spark properties and uses no RDDs. See the [open risks](#open-risks-to-check-on-the-first-run) |
| DataFrame caching | `df.cache()` supported on environment version 5+ when the "DataFrame caching on serverless compute" preview is enabled (enabled by default for most workspaces) | Bronze calls `df.cache()` once per file; environment version 5 is pinned. Open risk if the preview is off |
| Auto Loader trigger | `availableNow` supported and recommended; `processingTime` and continuous triggers are not supported | Bronze already uses `availableNow` only |
| Unity Catalog | One metastore; a default `workspace` catalog that all users can use | Default catalog in the bundle is `workspace`. Whether new catalogs can be created is not stated, so `claims` is optional (`--var catalog=claims`) |
| Volumes | Not listed as unsupported; workspace has default storage; managed Volumes need no external location | Two managed Volumes in `workspace.landing` |
| UI upload to a Volume | Up to 5 GB per file | The landed files are about 15 MB in 109 files |
| SQL warehouse | One, 2X-Small | Used only for setup and verification queries |
| Pipelines (Lakeflow Declarative Pipelines) | One active pipeline per type | Not used: the project uses a Lakeflow Job |
| Run time | Serverless runs stop after 7 days; quotas can shut compute down for the day | Job timeout 4 hours, task timeouts 15 to 90 minutes |
| Account features | No account console, SSO, SCIM; one workspace | Development mode under your own user; no service principal |
| Model registry | MLflow 3's default registry is Unity Catalog (`databricks-uc`); models need a signature | Relevant only when ML is adapted ([below](#ml-on-databricks-not-included-yet)) |
| Support | Free Edition is not covered by Databricks support or SLA | Troubleshooting is self-service |

**Not supported in Free Edition and therefore not used here:** classic clusters, instance pools,
init scripts, compute policies, custom storage locations, the account console, R and Scala.
None of them was part of the design. No part of the architecture had to change.

**Unknown until tried (documentation does not say):** creating catalogs other than `workspace`,
and whether Unity Catalog model registration works from serverless job compute. The
documented alternative for the first is the `workspace` catalog (the default here). The
second only matters for ML, which is not in the job.

## Layout on Databricks: Volumes, tables, job

**Schemas** (catalog `workspace`): `landing`, `bronze`, `silver`, `restricted`, `gold`.

**Volumes** (both managed, in `workspace.landing`):

| Volume | Path | Holds | Job access |
|---|---|---|---|
| `raw_files` | `/Volumes/workspace/landing/raw_files/` | Uploaded landed files: `_control/`, `policy_period/`, `quarantine/`, `claim_type_sample/` | Read only |
| `pipeline_state` | `/Volumes/workspace/landing/pipeline_state/` | `checkpoints/stream/<table>/` (Auto Loader), `checkpoints/bronze/<table>/state.json` (Bronze state), `lakehouse/_control/*.json` (stage reports) | Read and write |

**Tables** (Unity Catalog managed Delta tables, created by the pipeline's own SQL):

| Schema | Tables |
|---|---|
| `bronze` | `policy_period_raw`, `policy_period_quarantine`, `claim_type_sample_raw` |
| `silver` | `policy_period`, `policy_period_parse_errors`, `dim_contract_scd2`, `claim_type_sample`, `batch_log` |
| `restricted` | `policyholder_dates` (exact birth and licence dates) |
| `gold` | `dim_renewal_month`, `dim_contract`, `dim_vehicle_band`, `dim_driver_band`, `dim_area`, `dim_channel`, `dim_risk_type`, `fact_policy_period`, `mart_portfolio_monthly`, `mart_segment`, `mart_lapse_retention`, `mart_sensitivity`, `mart_claim_type_sample`, `api_segment_metrics` |

**Job** `claims-lakehouse-pipeline` (shown as `[dev <your short name>] claims-lakehouse-pipeline`
in development mode):

```mermaid
flowchart LR
    P[preflight<br/>read-only checks] --> B[bronze<br/>Auto Loader availableNow]
    B --> S[silver<br/>sql/silver]
    S --> G[gold<br/>sql/gold + disclosure audit]
    G --> V[verify<br/>stage reports + cross-layer checks]
```

| Task | What it runs | Fails when | Retries |
|---|---|---|---|
| `preflight` | Checks the landing ledger and reconciliation summary exist and are balanced, landed batches exist, and the four target schemas exist. Writes nothing | Any check fails (all problems listed at once) | 0 |
| `bronze` | `bronze.autoloader.main`: Auto Loader into Bronze, then the Bronze reconciliation | Reconciliation not balanced, checksum or row-count mismatch, conflicting batch | 1 |
| `silver` | `silver.run.run`: `sql/silver/*.sql` | Silver reconciliation not balanced | 1 |
| `gold` | `gold.run.run`: `sql/gold/*.sql`, disclosure audit before any mart is written | Grain check, crossfoot, sensitivity or disclosure audit fails | 1 |
| `verify` | `tasks.cross_layer_checks` on the three stage reports | Any of 10 checks fails (below) | 0 |

`verify` checks: Bronze, Silver and Gold each balanced; the Gold disclosure audit passed; Bronze
rows = Silver input rows; Silver rows = Gold fact rows; premium and claims cost equal in Silver
and Gold to the cent; zero-exposure rows equal in Silver and Gold (DD-022); landed quarantine
rows = Bronze quarantine rows. The same checks pass on the reports of the validated local
real-data run (`test_local_real_data_reports_pass_the_verify_checks`).

**Job parameters** (defaults come from bundle variables; change them per run with
`--params` or in the job's **Run now with different parameters** dialog):

| Parameter | Default |
|---|---|
| `catalog` | `workspace` |
| `landing_dir` | `/Volumes/workspace/landing/raw_files` |
| `state_dir` | `/Volumes/workspace/landing/pipeline_state` |
| `sql_dir` | `${workspace.file_path}/sql` (filled in at deploy time) |
| `bronze_schema`, `silver_schema`, `restricted_schema`, `gold_schema` | `bronze`, `silver`, `restricted`, `gold` |

The job has no schedule: it runs only when started. `max_concurrent_runs: 1` stops two runs
racing on the same checkpoint files. Failure e-mails go to the deploying user.

## Auto Loader and the Unity Catalog Volume

**Expected Volume path.** `/Volumes/workspace/landing/raw_files/`, with the same layout as the
local `data/landing/` folder:

```text
/Volumes/workspace/landing/raw_files/
├── _control/                   batch_ledger.json, reconciliation_summary.json, ...
├── policy_period/renewal_year=YYYY/renewal_month=MM/   part-*.csv + _batch.json
├── quarantine/policy_period/renewal_year=YYYY/renewal_month=MM/   quarantine-*.csv
└── claim_type_sample/source_version=2/                 part-*.csv + _batch.json
```

**How landed files get there.** Landing stays local: `python -m claims_lakehouse.land`
replays the verified source into `data/landing/` exactly as tested (step 4). You then upload
that folder to the Volume by hand (runbook step 5). The job never reads the raw source files,
and the bundle never uploads data (`sync` excludes `data/**`).

**File discovery.** Auto Loader in its default directory-listing mode, one stream per Bronze
table, on the globs `policy_period/*/*/part-*.csv`, `quarantine/policy_period/*/*/quarantine-*.csv`
and `claim_type_sample/*/part-*.csv`. Trigger `availableNow`: process every new file, then stop.
This is a replay of historical files, **not a live streaming source**.

**Schema handling.** Files are read with `cloudFiles.format=binaryFile`, whose schema is fixed
(`path`, `modificationTime`, `length`, `content`), so Auto Loader does no schema inference or
evolution and needs no `cloudFiles.schemaLocation`. The project's own schema gate compares each
file's header with the Bronze table (allowed: new columns, merged with Delta `mergeSchema`;
refused: missing or renamed columns), and malformed lines go to `_rescued_data`, as locally
([Bronze](bronze.md)).

**Checkpoint and state paths.**

| What | Path |
|---|---|
| Auto Loader checkpoint, one per table | `/Volumes/workspace/landing/pipeline_state/checkpoints/stream/<table>/` |
| Bronze per-batch state (layer 2 of idempotency) | `/Volumes/workspace/landing/pipeline_state/checkpoints/bronze/<table>/state.json` |
| Stage reconciliation reports | `/Volumes/workspace/landing/pipeline_state/lakehouse/_control/` |

The checkpoints live in their own Volume, never under a table's storage, as Databricks requires.

**Bronze target tables.** `workspace.bronze.policy_period_raw`,
`workspace.bronze.policy_period_quarantine`, `workspace.bronze.claim_type_sample_raw`.

**Required permissions** (Unity Catalog privileges of whoever runs the job; in development mode
that is you, and as the Free Edition workspace owner you normally hold them already):

| Object | Privileges |
|---|---|
| Catalog `workspace` | `USE CATALOG` (plus `CREATE SCHEMA` for the setup script) |
| Schema `landing` | `USE SCHEMA` (plus `CREATE VOLUME` for the setup script) |
| Volume `raw_files` | `READ VOLUME` (you also need `WRITE VOLUME` to upload) |
| Volume `pipeline_state` | `READ VOLUME`, `WRITE VOLUME` |
| Schemas `bronze`, `silver`, `restricted`, `gold` | `USE SCHEMA`, `CREATE TABLE`, `SELECT`, `MODIFY` |

Grant nothing on `restricted` or on `raw_files` to anyone else: both hold exact birth and
driving-licence dates ([privacy review](data_privacy_review.md)). Unity Catalog masks, row
filters and tags are **not configured** by this step.

**How the local and Databricks ingestion relate.** Only the stream source and the table
names differ. `ingest.run` (local) and `autoloader.main` (Databricks) both call
`run_streams`, which hands every micro-batch to the same `handle_microbatch`: checksum and
row-count checks, schema gate, exact-string parsing, audit columns, idempotent Delta append
with `txnAppId`, Bronze state. The comparison table is in
[Bronze](bronze.md#local-delta-oss-vs-databricks-auto-loader).

## Controls that carry over unchanged

| Control | How it is kept on Databricks |
|---|---|
| Reconciliation | Each stage writes the same report and the task fails if it is not balanced; `verify` adds the cross-layer checks |
| Idempotency | Same three Bronze layers (stream checkpoint, Bronze state, Delta `txnAppId`), Silver batch log + `MERGE`, Gold hash-guarded `MERGE`s. A rerun should ingest nothing and write nothing ([runbook step 10](#step-10-verify-the-run)) |
| Quarantine | Landing quarantine files are uploaded and ingested into `bronze.policy_period_quarantine`; `verify` checks landed = Bronze |
| DD-022 exposure rules | Unchanged `sql/silver` SQL; `verify` checks zero-exposure rows Silver = Gold |
| Gold privacy and suppression | Unchanged `sql/gold` SQL and the disclosure audit, which runs before any mart is written; bands only in Gold |
| Restricted dates | Exact dates only in `restricted.policyholder_dates`, in its own schema |
| ML caveats and feature restrictions | ML is not run on Databricks; the caveat and the feature allow-list are untouched |
| Synthetic data | Never uploaded (`tests/**` excluded from sync); the `record_origin` guard still refuses to mix origins |

## ML on Databricks: not included yet

The step 9 ML workflow cannot be run appropriately as a job task without code changes, so
the job stops at Gold. It is not silently left out: the job file says so and a test checks it.

What blocks it:

1. **Tracking and registry.** `train.log_to_mlflow` points MLflow at a local SQLite store and a
   local registry. On Databricks it would need the workspace tracking server, an experiment
   path under `/Users/<you>/`, and Unity Catalog model names (`workspace.<schema>.claims_frequency`).
2. **Signatures.** Unity Catalog requires a model signature on every version; the current
   logging does not pass one.
3. **Serialization.** MLflow 3 saves scikit-learn models with `skops`, and the local job trusts
   a fixed list of types. The serverless environment's packages (scikit-learn 1.6.1,
   `mlflow-skinny` 3.8.1 in environment version 5) differ from the pinned local versions
   (scikit-learn 1.10.0, MLflow 3.18.2), so results would have to be re-validated.
4. **Access mode.** The model-lifecycle page says ML workloads need **Dedicated** access mode,
   while serverless job compute uses standard access mode. Whether Unity Catalog registration
   works from a serverless job in Free Edition is not documented.

Proposal (not implemented, needs approval): add a `RUN_TARGET=databricks` branch in
`log_to_mlflow` (workspace tracking, `databricks-uc` registry, three-level names, signatures
from an input example), pin scikit-learn in the job environment, add a separate `ml` task after
`gold`, then rerun the step 9 evaluation there and compare it with the local results before
reporting anything. The caveat, ablation, split and selection rules would not change.

## Open risks to check on the first run

These follow from documented serverless behaviour, or from behaviour the documentation does
not describe. They are why the first run must be treated as a test, not a result.

| # | Risk | Why | What to look for / proposed fix (not applied) |
|---|---|---|---|
| R1 | `foreachBatch` closure state | On serverless (Spark Connect) the `foreachBatch` function is serialized; the docs require referenced objects to be serializable. Bronze's function captures the outer `spark` session and appends to a Python list (`log`) | If Bronze fails at `start()`, or the run log is empty while rows arrive: use `batch_df.sparkSession` inside the function and rebuild the log from the Bronze state files. Shared code, so this needs approval |
| R2 | File I/O inside `foreachBatch` | Bronze reads `_batch.json` from the landing Volume and writes `state.json` to the state Volume from inside the function. The docs do not say whether that works there | A permission or "file not found" error in the `bronze` task |
| R3 | `df.cache()` | Needs the serverless caching preview (default on for most workspaces) | An error naming `cache`/`persist`: enable the preview, or drop the cache on Databricks (two recounts instead) |
| R4 | `delta.tables.DeltaTable` | Bronze uses `DeltaTable.forName(...).history()` to read commit metadata. Its availability through Spark Connect on serverless is not confirmed | `ModuleNotFoundError: delta` or an unsupported-operation error |
| R5 | Wheel lookup | `package_name: claims_lakehouse` is the wheel's file name; the distribution is `claims-lakehouse`. The docs do not say how names are normalized | "entry point not found": change `package_name` to `claims-lakehouse` |
| R6 | Wheel path in a serverless environment | `dependencies: ../dist/*.whl` follows the bundle examples for pipelines; the docs show workspace and Volume paths for jobs | `bundle validate` or deploy error about the path: point it at the uploaded artifact path the CLI reports |
| R7 | SQL dialect | `sql/silver` and `sql/gold` were tested on Delta Lake OSS, not on Databricks SQL with ANSI mode on (the serverless default) | A parse or cast error in `silver` or `gold` |
| R8 | Environment version | Version 5 is the newest listed in the release notes; check it is offered in your workspace | Deploy error naming `environment_version`: set `--var environment_version=4` |

## Runbook: what you do by hand

Nobody but you signs in, creates anything or uploads anything. Steps 6 onwards change your
workspace, so do them only once you have decided to deploy. Commands are for PowerShell in
the repository root.

### Step 1: Prepare the landed files locally

You need the landed files from the verified local pipeline:

```powershell
python scripts/download_data.py
python -m claims_lakehouse.land
```

Check `data/landing/_control/reconciliation_summary.json` says `"balanced": true`. The folder
is about 15 MB in 109 files. It contains exact birth and driving-licence dates (the source
records), so treat the upload as moving personal data into your workspace.

### Step 2: Open the workspace

1. Go to the Free Edition sign-up page linked from
   [Sign up for Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
   and sign in with e-mail (one-time code), Google or Microsoft.
2. Note the workspace URL in the browser's address bar (it ends in `.cloud.databricks.com`).
   You will need it in step 6. It is not stored in this repository.

### Step 3: Find the compute and the SQL warehouse

1. In the left sidebar open **SQL Warehouses** (or **Compute**). Free Edition has exactly one
   SQL warehouse, size 2X-Small. Start it if it is stopped. You use it for steps 4 and 10.
2. There are no clusters to create: jobs use serverless compute automatically.

### Step 4: Create the schemas and Volumes

1. Open **Catalog** in the sidebar and check a catalog named `workspace` exists.
2. Open **SQL Editor**, choose the SQL warehouse, paste the contents of
   [`sql/databricks/00_setup_objects.sql`](../sql/databricks/00_setup_objects.sql) and run it.
3. In **Catalog → workspace**, you should now see the schemas `landing`, `bronze`, `silver`,
   `restricted`, `gold`, and under `landing` the Volumes `raw_files` and `pipeline_state`.

If you would rather use a catalog named `claims`, try `CREATE CATALOG claims;` first. If Free
Edition refuses, stay with `workspace` (the documented default). If it works, replace
`workspace.` in both SQL files and add `--var catalog=claims` to every bundle command below.

### Step 5: Upload the landed files into the Volume

Option A, the CLI (keeps the folder structure in one command; needs step 6's login first):

```powershell
databricks fs cp -r data/landing dbfs:/Volumes/workspace/landing/raw_files --overwrite -p claims-free
databricks fs ls dbfs:/Volumes/workspace/landing/raw_files -p claims-free
```

The listing must show `_control`, `policy_period`, `quarantine` and `claim_type_sample` directly
under `raw_files`. If they appear one level lower (for example under `raw_files/landing/`),
move them up or rerun the copy with the destination adjusted. The CLI needs the `dbfs:/`
prefix for Volume paths.

Option B, the browser: **Catalog → workspace → landing → raw_files → Upload to this volume**.
The browser uploads files, not folder trees, so recreate each folder first (**Create
directory**) and upload into it. With 109 files in 81 folders, option A is much less work.

### Step 6: Install the Databricks CLI and sign in (on your machine)

```powershell
winget install Databricks.DatabricksCLI
```

Open a new terminal, then check the version is 0.218.0 or newer:

```powershell
databricks -v
```

Sign in with OAuth in your browser (replace the URL with yours from step 2):

```powershell
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile claims-free
```

The login is stored in your user profile (`.databrickscfg`, git-ignored), never in the
repository. Do not create or paste personal access tokens into any file here.

### Step 7: Validate the bundle

```powershell
databricks bundle validate -t free -p claims-free
```

Expected: a summary naming the bundle `insurance_claims_lakehouse`, target `free`, your user
and workspace, and `Validation OK!`. Fix any error before going on (see
[troubleshooting](#troubleshooting)). Validation reads your workspace identity but deploys nothing.

### Step 8: Deploy the bundle (only after you authorize deployment)

The build step needs Python with `pip` on your PATH (it runs
`python -m pip wheel --no-deps --wheel-dir dist .`).

```powershell
databricks bundle deploy -t free -p claims-free
```

This builds the wheel, uploads it and the `sql/` folder to
`/Workspace/Users/<you>/.bundle/insurance_claims_lakehouse/free/`, and creates the job
`[dev <your short name>] claims-lakehouse-pipeline`. It creates no schemas, Volumes or tables.

### Step 9: Run the job manually

```powershell
databricks bundle run -t free -p claims-free claims_pipeline
```

Or in the browser: **Jobs & Pipelines → [dev …] claims-lakehouse-pipeline → Run now**. To change
a parameter for one run, use **Run now with different parameters**, or for example:

```powershell
databricks bundle run -t free -p claims-free claims_pipeline --params catalog=claims
```

Watch the run graph: `preflight → bronze → silver → gold → verify`. Each task's output
(the JSON it prints) is on the task's run page.

### Step 10: Verify the run

1. The `verify` task succeeded and its output lists 10 checks, all `"ok": true`.
2. In the SQL editor run [`sql/databricks/90_verify_counts.sql`](../sql/databricks/90_verify_counts.sql).
   Every `actual_rows` must equal `expected_rows`, the money totals must be
   `33318874.23 | 16186963.79 | 41610 | 14835`, and `record_origin` must show only the real
   source. These expected values come from the validated local run on the same landed files
   ([reconciliation](reconciliation.md)).
3. Open the stage reports in **Catalog → workspace → landing → pipeline_state →
   lakehouse/_control** and check each has `"balanced": true`.
4. **Idempotency:** run the job a second time. Each task prints a `this_run` block: `bronze`
   must show `"files_ingested": 0`, `silver` `"batches_processed": 0`, and `gold` 0 rows
   inserted, updated or deleted for every table. The counts in step 2 must not change.
   (If risk R1 applies, the Bronze file count may read 0 on the first run too; then rely on
   the table counts.)
5. Record the run URL, date and results in `docs/test_validation.md` before describing the
   deployment as run anywhere in the README.

### Cleaning up

`databricks bundle destroy -t free -p claims-free` deletes the job and the uploaded files. It
does not touch the schemas, Volumes or tables, which are not bundle resources; drop those by
hand if you want them gone.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| `bundle validate`: not authenticated / no host | No CLI login, or wrong profile | Repeat step 6; pass `-p claims-free` |
| `bundle validate`: CLI too old | Bundles need CLI 0.218.0+ | `winget upgrade Databricks.DatabricksCLI` |
| Deploy: wheel build fails | `python` not on PATH, or no `pip` | Run the build command by hand; use the same Python as for local development |
| Deploy: error about `environment_version` | Version 5 not offered | `--var environment_version=4` (risk R8) |
| `preflight`: "upload the landed files first" | Files not in the Volume, or one level too deep | Repeat step 5 and check the listing |
| `preflight`: "schema … does not exist" | Setup script not run, or another catalog | Run step 4; match `--var catalog` |
| `PERMISSION_DENIED` on a Volume or schema | Missing privilege | Grant yourself the privileges in the permissions table above (as owner, in **Catalog → Permissions**) |
| `bronze`: entry point not found | Wheel name normalization (risk R5) | Set `package_name: claims-lakehouse` |
| `bronze`: error at stream `start()` or about serialization | Risk R1 | Stop and report; the fix touches shared code |
| `bronze`: error about `cache`/`persist` | Risk R3 | Enable the caching preview, or report |
| `bronze`: `IntegrityError` checksum or row count | Files changed or partly uploaded | Re-upload with `--overwrite`; never edit landed files |
| `silver`/`gold`: SQL parse or cast error | Risk R7 | Report the statement and error; do not edit SQL in the workspace |
| `verify` fails | A layer disagrees with another | Do not rerun blindly: read the failing check and the stage reports |
| Compute shut down mid-run | Free Edition daily quota | Wait for the reset and rerun; idempotency makes the rerun safe |

## What was validated locally, and what was not

**Validated without a workspace** (`tests/test_databricks_bundle.py`, in CI):

- Both YAML files parse; only known top-level bundle keys; the `free` target is development mode.
- No workspace host, token, password or secret in the bundle files.
- Every `${var.*}` reference is defined; every task argument comes from a defined job parameter.
- Tasks form the strict chain `preflight → bronze → silver → gold → verify`, all serverless
  `python_wheel_task`s with a defined environment; no schedule; one run at a time; no ML task.
- The entry point named in the job exists in `pyproject.toml`; the wheel builds as pure Python
  (`py3-none-any`) with that console script and without PySpark (built by hand in step 11).
- Task arguments, with the default parameters, parse into Volume paths, Unity Catalog table
  names (`workspace.bronze.policy_period_raw`, …) and the existing `sql/` folders.
- The setup SQL creates exactly the schemas and Volumes the bundle expects; the verification
  SQL names only tables the pipeline writes.
- `preflight`, `verify` and the "unbalanced stage fails" rule, with fake Spark catalog objects.
- The reports from the validated local real-data run pass all 10 `verify` checks.

**Not validated:**

- `databricks bundle validate`: the Databricks CLI is not installed on the development machine,
  and validation needs a workspace login, which is out of scope until you authorize it.
- Anything that needs a workspace: deployment, Auto Loader, Unity Catalog tables and Volumes,
  serverless behaviour (risks R1 to R8), the SQL on Databricks, run times.

## Sources

Official Databricks documentation, read on 2026-12-18:

- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Sign up for Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
- [Create your first table and grant privileges](https://docs.databricks.com/aws/en/getting-started/create-table) (default `workspace` catalog)
- [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations)
- [Run your Lakeflow Jobs with serverless compute](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)
- [Serverless environment dependencies](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
- [Serverless release notes](https://docs.databricks.com/aws/en/release-notes/serverless/) and [environment version 5](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/five)
- [Auto Loader with Unity Catalog](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/unity-catalog) and [schema inference](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [Volumes](https://docs.databricks.com/aws/en/volumes/), [working with files in Volumes](https://docs.databricks.com/aws/en/volumes/volume-files), [Volume privileges](https://docs.databricks.com/aws/en/volumes/privileges)
- [Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/), [configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/settings), [variables](https://docs.databricks.com/aws/en/dev-tools/bundles/variables), [examples](https://docs.databricks.com/aws/en/dev-tools/bundles/examples), [Python wheels](https://docs.databricks.com/aws/en/dev-tools/bundles/python-wheel), [deployment modes](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes)
- [Bundle commands](https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands), [fs commands](https://docs.databricks.com/aws/en/dev-tools/cli/reference/fs-commands), [CLI install](https://docs.databricks.com/aws/en/dev-tools/cli/install)
- [Python wheel task](https://docs.databricks.com/aws/en/jobs/python-wheel), [foreachBatch](https://docs.databricks.com/aws/en/structured-streaming/foreach)
- [Manage model lifecycle in Unity Catalog](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/)
