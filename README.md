# Insurance Claims Lakehouse

An end-to-end insurance claims analytics platform built on a **real, anonymized
motor insurance portfolio** (105,555 policy-period records as published,
Spain, 2015–2018).
It ingests the portfolio incrementally into a Delta Lake medallion architecture,
tracks policy history over renewals, computes claims-ratio, frequency and
severity marts in SQL, trains claims frequency and annual cost models with
MLflow, and serves dashboard-ready Gold tables plus a policy review queue,
with data-quality controls and privacy governance throughout.

It is designed to run three ways from one codebase: **locally in Docker** (implemented and
tested), on **Databricks Free Edition** (serverless; **run on 2026-12-18**, results equal to the local run),
and with an optional **AWS** landing zone.
**Snowflake** load scripts reproduce the Gold marts in a second warehouse.

> **Status: under construction.** Built in small, reviewable steps. The table
> below shows what exists today. Numbers will only appear in this README
> once they come from an actual run.

> **ML caveat.** The prior-period claims pattern is an unexplained property of the
> source data: a period after a claim-free period almost never has a claim, while one
> after several claims usually does. The ML features built from earlier periods are
> timing-valid, but their predictive performance must not be presented as ordinary
> insurance pricing performance. The ablation model without those features is the
> defensible comparison, and it improves only modestly on a portfolio average
> ([details](docs/ml.md#the-prior-period-claims-pattern)).

> **Databricks deployment: RUN on Free Edition on 2026-12-18.**
>
> | | Status |
> |---|---|
> | Locally implemented and tested | Landing, Bronze, Silver, Gold, reconciliation, ML: CI on synthetic data, Docker on the real data ([test validation](docs/test_validation.md)) |
> | Run on Databricks Free Edition | Asset Bundle validated and deployed; Lakeflow Job `preflight → bronze → silver → gold → verify` on serverless, Auto Loader on a Unity Catalog Volume. Load run succeeded with all 10 `verify` checks; every count and money total equals the local Docker run (105,457 fact rows, €33,318,874.23 premium, €16,186,963.79 claims cost); a rerun wrote nothing ([evidence](docs/databricks_deployment.md#first-workspace-run-2026-12-18)) |
> | Unity Catalog governance (step 12) | Column mask on the exact dates in `restricted.policyholder_dates`, governed classification and personal-data tags, comments on every table, lineage checked; mask enforcement shown for the owner only (no second principal exists in Free Edition); grants prepared as a template but **not applied**, because the workspace has no grantable principal besides the owner ([governance](docs/governance.md)) |
> | Dashboard (step 13) | AI/BI dashboard over the four published Gold marts only, deployed with the bundle and published without embedded credentials: mature-only headline KPIs, monthly trends, segments, lapse and retention, immature 2018 periods in grey and kept out of the headline, suppressed groups left empty. Every dataset executed and reconciled on the warehouse; **rendering not visually checked and no screenshots** (no browser was available) ([dashboard](docs/dashboard.md)) |
> | Not done on Databricks | ML (not part of the job, [DD-031](docs/design_decisions.md#dd-031--ml-stays-out-of-the-databricks-job-until-it-is-adapted)), dashboard screenshots |

## Business problem

A motor insurer needs to know, by segment, whether premiums cover claims
(**claims ratio**), how often policies claim (**frequency**), how costly
claims are (**severity**), and which policies need a closer look. Answering
this reliably requires trustworthy history across policy renewals, data-quality
controls, and protection of personal data such as birth dates.

## Architecture

```mermaid
flowchart LR
    A[Mendeley Data<br/>CC BY 4.0 source] -->|download + SHA-256 check| B[Raw files<br/>git-ignored]
    B -->|replay by renewal month| C[Landing zone<br/>renewal_year=/renewal_month=<br/>local · UC Volume · S3]
    B -->|rule failures + reason codes| Q[Quarantine]
    C -.->|optional| L[AWS Lambda<br/>file validator]
    C -->|Auto Loader<br/>incremental| D[Bronze<br/>source columns + audit cols]
    D -->|SQL: clean, MERGE, SCD2| E[Silver<br/>policy periods, contract history]
    E -->|SQL: star schema + marts| F[Gold<br/>facts, dims, marts]
    F --> M[ML: frequency + cost models<br/>MLflow tracking + registry]
    M -->|batch scores, actual vs expected| F
    F --> G[Databricks SQL dashboard<br/>+ review-queue API view]
    F --> S[Snowflake<br/>load scripts + policies]
```

## Skills coverage and status

| # | Skill | Evidence (files / features) | Status |
|---|---|---|---|
| 1 | SQL | Silver/Gold `.sql` transformations, star-schema DDL, claims-ratio and frequency/severity queries | In progress. **Done:** Silver in 12 SQLFluff-clean files ([`sql/silver`](sql/silver)): typing, CDC `MERGE`, SCD Type 2, window-based lagged features, reconciliation. **Gold** in 9 SQLFluff-clean files ([`sql/gold`](sql/gold)): star schema (one fact, seven dimensions incl. SCD2 contract), claims-ratio / frequency / severity / retention marts with explicit populations, cell-level suppression, cross-foot queries ([docs](docs/gold.md)) |
| 2 | Python | Download + checksum verification, PySpark ingest, data-quality checks, ML, pytest | In progress: verified download, source profiling, env-var config, landing/replay, Bronze, Silver and Gold packages, a linear-algebra disclosure audit, the ML package, the Databricks job entry point, the governance runner, the dashboard builder; 381 tests, of which 27 need the downloaded real data (skipped in CI). The full Docker run at the end of step 9 passed all 267 tests that existed then, 0 skipped, in 59 min 58 s ([validation record](docs/test_validation.md)) |
| 3 | AWS | Terraform S3 + least-privilege IAM, Lambda file validator, env-var config | Planned |
| 4 | Data pipelines | Lakeflow Job with dependencies/retries/alerts, incremental replay, idempotent reruns | In progress. **Done:** renewal-month replay with idempotent batches and ledger ([`land`](src/claims_lakehouse/land)); Bronze, a checkpointed `availableNow` ingestion with three-layer idempotency ([`bronze`](src/claims_lakehouse/bronze)); **real-data Bronze Delta ingestion validated in Docker**: 7/7 real-data tests, 37 batches, 105,457 rows in Bronze + 98 in quarantine + 0 rejected = 105,555, every batch balanced, rerun ingested nothing ([evidence](docs/bronze.md#real-data-status-step-5-delta-write-validated-in-docker)); Spark/Delta tests passing in CI on synthetic fixtures (37, Bronze and Silver); **Silver** incremental CDC on the real data in Docker: 105,457 Bronze rows → 105,457 Silver rows, 0 parse errors, balanced, rerun a no-op ([evidence](docs/silver.md#real-data-results-docker)); **Gold** rebuilt from Silver with hash-guarded MERGEs: 105,457 fact rows, rerun commits 0 inserted / updated / deleted rows in all 14 tables ([evidence](docs/gold.md#real-data-results-docker)). **Run on Databricks Free Edition (2026-12-18):** the Lakeflow Job in a Databricks Asset Bundle, a strict chain `preflight → bronze → silver → gold → verify` with retries on the idempotent stages, one run at a time, and a stage that fails whenever a reconciliation is not balanced; load run 9.0 min, idempotent rerun 3.9 min with nothing written ([job](resources/claims_pipeline.job.yml), [evidence](docs/databricks_deployment.md#first-workspace-run-2026-12-18)). **Not done:** alerts beyond failure e-mail |
| 5 | Databricks | Delta medallion, Unity Catalog names, Auto Loader, Asset Bundle, SQL dashboard | In progress. **Done:** Bronze, Silver and Gold Delta tables named `claims.bronze.*` / `claims.silver.*` / `claims.gold.*` locally (`UC_CATALOG=claims`; on Databricks the catalog is a job parameter, default `workspace`), written with Delta Lake OSS (real data, in Docker) and tested in CI, including Delta `MERGE`. **Run on Databricks Free Edition (2026-12-18):** Asset Bundle ([`databricks.yml`](databricks.yml)) validated and deployed (serverless, development mode), Lakeflow Job, Auto Loader Bronze reading a Unity Catalog Volume, `workspace` catalog schemas and Volumes ([setup SQL](sql/databricks/00_setup_objects.sql)); results equal the local Docker run, verify 10/10 ([evidence](docs/databricks_deployment.md#first-workspace-run-2026-12-18), runbook in [deployment](docs/databricks_deployment.md)). One Databricks-only Bronze bug found and fixed ([DD-032](docs/design_decisions.md#dd-032--bronze-table-checks-compare-by-value-each-deployed-wheel-gets-a-unique-version)). Unity Catalog governance applied (step 12, [governance](docs/governance.md)). AI/BI dashboard deployed from Gold marts only and validated through the API and warehouse (step 13, [dashboard](docs/dashboard.md)). **Not done:** visual check and screenshots of the dashboard |
| 6 | AI / ML | Frequency (Poisson) and severity (Gamma) models, expected cost, time-based split, MLflow, drift check | **Done (local, with a caveat).** Read the caveat above first. Poisson and Gamma GLM baselines vs gradient-boosting challengers, exposure offset, two-stage expected cost, chronological split (train Nov 2015 – Jun 2017, test Jul – Dec 2017, 2018 scored as immature only), selection on a validation slice by a rule fixed in advance; a first-class **ablation** without the prior-period features; every metric split by first- vs later-observed periods; explicit feature allow-list with an end-to-end leakage test; local MLflow tracking and registry; Gold scores and a suppressed review queue ([ML](docs/ml.md), [evaluation](docs/ml_evaluation.md), model cards for [frequency](docs/model_cards/claims_frequency.md) and [severity](docs/model_cards/claims_severity.md)). Ablation frequency model: Poisson deviance 1.556 vs 1.630 for the training average (D² 0.05). Severity: no model meaningfully beats the flat average. **Not done:** Databricks / remote MLflow, any production use |
| 7 | Data quality | Quarantine with reasons, dedup, CDC MERGE, SCD2 history, reconciliation report | In progress: quarantine with reason codes, reject path, duplicate counts, batch-level reconciliation at landing; landing→Bronze reconciliation recounted from the Delta tables (balanced on the real data), rescued malformed lines, schema drift gate; **Silver:** strict parsing with retained parse-failure flags and a parse-error table, CDC `MERGE` (late, duplicate and stale batches tested), SCD2 history with continuity checks, claim-type sample dedup (7,366 → 7,234), Bronze→Silver reconciliation (balanced). 404 periods whose contract lapsed before the period began get zero exposure but keep their premium and claim cost; metric populations exclude them explicitly ([DD-022](docs/design_decisions.md#dd-022--lapse-date-before-the-period-start-zero-exposure-approved)); **Gold:** fact reconciles to Silver (rows, premium, claim cost, claims, exposure), SCD2 join guard, 15 mart cross-foot checks and 12 sensitivity ties to Silver, all passing on the real data; **end-to-end reconciliation** source → landing → Bronze → Silver → Gold with rows, euros and exposure at every stage, per-batch balance, idempotency at every layer, SCD2 and leakage checks, and a reviewer gate table generated from aggregate-only evidence ([report](docs/reconciliation.md)) |
| 8 | Snowflake | Gold export, stage + `COPY INTO`, masking and row-access policies | Planned |
| 9 | Data governance | UC column masks, row filters, tags, grants, privacy review, audit columns | In progress: [privacy review](docs/data_privacy_review.md), raw data excluded from git, `record_origin` guard keeping synthetic data out of pipeline tables, audit and lineage columns on every Bronze row; exact birth/licence dates split into `restricted.policyholder_dates` (Silver `policy_period` holds ages only); **Gold:** bands only (no dates or whole-year ages in any Gold table, tested), groups under 10 contracts suppressed with complementary suppression and a pre-publication audit that no hidden group is recoverable ([DD-024](docs/design_decisions.md#dd-024--disclosure-control-one-cell-model-complementary-suppression-audit-gate)). **ML:** bands-only feature allow-list enforced on every fit and prediction; score and queue tables without personal dates, ages or bands; queue summary suppressed by the same rule ([DD-029](docs/design_decisions.md#dd-029--scores-and-review-queue-in-gold-outside-the-gold-rebuild)). **Unity Catalog (step 12, Databricks Free Edition):** column mask on `restricted.policyholder_dates` exact dates (enforced; tested as the owner only, no second principal exists), governed `claims_classification` and `claims_personal_data` tags plus system `class.date_of_birth` / `class.age` tags, comments on all 23 tables, column lineage checked (no exact-date lineage into Gold), `preflight` fails if the job identity is masked ([governance](docs/governance.md), [DD-033](docs/design_decisions.md#dd-033--governance-masks-on-the-restricted-dates-grants-as-a-template-in-a-one-user-workspace)). **Not done:** grants (template only; Free Edition offers no grantable principal besides the owner), masks on Bronze and the raw Volume (protected only by ownership), row filters (no rule needs one) |
| 10 | BI | Claims-ratio, frequency/severity and review-queue marts, dashboard, saved queries | In progress. **Done:** dashboard-ready Gold marts (portfolio by renewal month, risk type / area / channel / age-band segments, lapse and retention, metric sensitivity, labelled claim-type sample), a documented API-ready view contract ([docs](docs/gold.md#api-ready-view)), and the ML review-queue tables (row-level queue without personal attributes, plus a suppressed segment summary; [docs](docs/ml.md#scoring-and-the-review-queue)). **Dashboard (step 13):** four-page Databricks AI/BI dashboard on the published marts only (portfolio overview, monthly performance, segment analysis, lapse and retention); queries versioned as SQL and the exported `.lvdash.json` deployed by the bundle ([dashboard](docs/dashboard.md)). **Not built:** dashboard screenshots, saved queries, API server |
| + | Engineering | CI (ruff, sqlfluff, pytest), pinned Docker runtime, ERD, Terraform | In progress. **Done:** CI with mandatory Spark tests; pinned Docker image (Python 3.12, Java 17, PySpark 4.3.0, delta-spark 4.5.0) built and used for the real-data Spark/Delta run; Gold [ERD](docs/gold.md#erd); reproducible reconciliation evidence (`python -m claims_lakehouse.reconcile build`), guarded so only aggregates can be committed. **Not started:** Terraform |

## Data

- **Source:** Lledó, J., & Pavía, J. M. (2024). *Dataset of an actual motor
  vehicle insurance portfolio* (Version 2). Mendeley Data.
  https://doi.org/10.17632/5cxyb5fp4f.2 — licensed
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Monetary definitions:** all amounts are in **euros**. Premium is the annual premium
  after taxes, including internal and external expenses (not earned premium), so the
  project reports a **claims ratio**, not a loss ratio. Claim cost is payments plus
  reserves (incurred-like). Source: Segura-Gisbert, Lledó & Pavía (2025), *European
  Actuarial Journal* 15:241–253, https://doi.org/10.1007/s13385-024-00398-0. The data was
  extracted in 2019 and recent claims were still developing, so 2018 periods are
  flagged immature.
- **Changes:** records are replayed in time order, standardized, validated,
  aggregated, modelled, and personal date fields are masked or banded. Full
  details in [`DATA_LICENSE.md`](DATA_LICENSE.md).
- **No endorsement:** the dataset authors have not reviewed or endorsed this project.
- **Not redistributed:** raw data is downloaded at run time (`python scripts/download_data.py`),
  checked against the published SHA-256 hashes, and never committed.
- **Profile:** [`docs/data_profile.md`](docs/data_profile.md) gives aggregate facts about the
  source (grain, missing values, leakage test, exposure, privacy risk), generated by
  `scripts/profile_data.py`.
- **Scope of results:** a single Spanish motor portfolio, 2015–2018. Results
  do not generalize to other markets, products or periods.
- **Synthetic fixtures:** small hand-written records under
  `tests/fixtures/synthetic/` are used **only** in tests for behaviours the
  source cannot show (for example CDC deletes). They never enter pipeline tables.

## Running it

Implemented so far: download, profiling, renewal-month landing and Bronze. Later stages
add their own instructions as they land.

**Windows (PowerShell), Python 3.11+**, no Docker needed for these steps:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
Copy-Item .env.example .env              # then edit .env if you want other paths
python scripts/download_data.py          # downloads + verifies SHA-256 and row counts
python -m claims_lakehouse.land --through 2016-06   # land the first months only
python -m claims_lakehouse.land                     # land the remaining months
python -m claims_lakehouse.land --batch 2016-01     # rerun one batch: no-op, proves idempotency
pytest -q                                # unit tests + real-data tests when data is present
```

On macOS/Linux, use `source .venv/bin/activate` and `cp .env.example .env`.

**Bronze (Spark + Delta Lake)** needs Java 17 and Linux, or the Docker image. On Windows
without Hadoop binaries, Spark cannot write files and the Spark tests are skipped
([DD-018](docs/design_decisions.md#dd-018--where-spark-runs-ci-and-docker-not-the-windows-host)).

```bash
pip install -e ".[spark,dev]"
python -m claims_lakehouse.bronze   # ingest new landed batches into Delta, print reconciliation
python -m claims_lakehouse.bronze   # rerun: ingests nothing, still balanced
```

Tables are written under `LAKEHOUSE_DIR/<catalog>/bronze/<table>` and the reconciliation
under `LAKEHOUSE_DIR/_control/`. See [`docs/bronze.md`](docs/bronze.md).
Real-data Delta validation passed in the Docker image. The evidence and the commands
to reproduce it are in [`docs/bronze.md`](docs/bronze.md#real-data-status-step-5-delta-write-validated-in-docker).

**Silver (Spark SQL + Delta `MERGE`)** runs the SQL files in [`sql/silver/`](sql/silver) in order:

```bash
python -m claims_lakehouse.silver   # merge new Bronze batches into Silver, print reconciliation
python -m claims_lakehouse.silver   # rerun: no new batches, nothing rewritten, still balanced
```

Rules, schemas and the real-data results are in [`docs/silver.md`](docs/silver.md).

**Gold (Spark SQL)** rebuilds the star schema and suppressed marts from Silver
([`sql/gold/`](sql/gold)); a disclosure audit runs before any mart is written:

```bash
python -m claims_lakehouse.gold     # rebuild Gold, print reconciliation and audit result
python -m claims_lakehouse.gold     # rerun: nothing inserted, updated or deleted
```

Star schema, ERD, metric populations, suppression and the API-ready view contract:
[`docs/gold.md`](docs/gold.md).

**End-to-end reconciliation** rebuilds the pipeline twice from the verified raw files in an
empty directory and writes an aggregate-only evidence file, from which the tables of
[`docs/reconciliation.md`](docs/reconciliation.md) are rendered:

```powershell
docker run --rm -v "${PWD}:/app" claims-lakehouse python -m claims_lakehouse.reconcile build
python -m claims_lakehouse.reconcile check   # evidence is aggregate-only and the report matches it
```

**ML (step 9)** trains on Silver, logs to a local MLflow store, and writes scores and the
review queue to Gold ([`docs/ml.md`](docs/ml.md)):

```powershell
docker run --rm -e SPARK_DRIVER_MEMORY=4g -v "${PWD}:/app" claims-lakehouse python -m claims_lakehouse.ml
```

Outputs land under `data/landing/` (git-ignored). The batch ledger and reconciliation
files are in `data/landing/_control/`. The landing layout is described in
[`docs/table_design.md`](docs/table_design.md#raw-landing-step-4-implemented).

**Databricks (run on Free Edition, 2026-12-18; [evidence](docs/databricks_deployment.md#first-workspace-run-2026-12-18)).** The runbook, Free
Edition limits, Volume paths and permissions are in
[`docs/databricks_deployment.md`](docs/databricks_deployment.md). After the one-time setup
(sign in, setup SQL, upload `data/landing/` to the Volume), the commands are:

```powershell
databricks bundle validate -t free -p claims-free
databricks bundle deploy -t free -p claims-free
databricks bundle run -t free -p claims-free claims_pipeline
```

Docker (pinned Spark/Delta runtime: Python 3.12, Java 17, PySpark 4.3.0, delta-spark 4.5.0):

```powershell
docker build -t claims-lakehouse .
docker run --rm claims-lakehouse pytest -q -rs                                          # synthetic tests, Spark required
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -m realdata   # real-data tests (data/ mounted, not copied)
```

**Latest full validation (end of step 9).** The whole suite ran in Docker with the downloaded,
SHA-256-verified data mounted: **267 passed, 0 failed, 0 skipped in 59 min 58 s**, including all
26 real-data tests. The 14 warnings all come from third-party libraries (PySpark with pandas 3,
SQLAlchemy inside MLflow), none from project code. Command:

```powershell
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -p no:cacheprovider --junitxml=data/evidence/pytest-docker.xml
```

GitHub Actions CI is a different check: it has no access to the real data, so it runs the same
241 synthetic and unit tests and **skips** the 26 real-data tests (latest run: 241 passed,
26 skipped). Details: [`docs/test_validation.md`](docs/test_validation.md).

## Documentation

| Document | Contents |
|---|---|
| [Design decisions](docs/design_decisions.md) | DD-001 to DD-033: what was decided, why, and the trade-offs |
| [Data dictionary](docs/data_dictionary.md) | Every column by layer, with leakage, look-ahead and privacy flags |
| [Metric definitions](docs/metric_definitions.md) | Claims ratio (headline and all), exposure, frequency, severity, review queue |
| [ML](docs/ml.md) | Step 9: caveat, population and split, models, full vs ablation results, first- vs later-observed periods, MLflow, scoring and review queue, limitations |
| [ML evaluation](docs/ml_evaluation.md) | Every metric, calibration, segment and drift table, generated from the run |
| [ML features](docs/ml_features.md) | Feature dictionary: definitions, availability timing, exclusions, leakage safeguards |
| Model cards: [frequency](docs/model_cards/claims_frequency.md), [severity](docs/model_cards/claims_severity.md) | Intended use, data, performance against baselines, limitations |
| [ML plan](docs/ml_plan.md) | The pre-step-9 plan (superseded by ML) |
| [Table design](docs/table_design.md) | Landing, Bronze, Silver and Gold tables |
| [Bronze](docs/bronze.md) | Bronze schema, `NA` handling, idempotency, schema drift, local Delta OSS vs. Databricks Auto Loader |
| [Silver](docs/silver.md) | Parsing rules, CDC `MERGE`, SCD Type 2, exposure and maturity, leakage-safe lags, reconciliation and real-data results |
| [Reconciliation](docs/reconciliation.md) | End-to-end source → Gold reconciliation, reviewer gate table, batch balance, idempotency, SCD2, leakage and privacy checks, reproduction commands |
| [Gold](docs/gold.md) | Star schema and ERD, marts, metric populations, small-group suppression and audit, API-ready view contract, reconciliation and real-data results |
| [Data profile](docs/data_profile.md) | Aggregate facts about the source |
| [Privacy review](docs/data_privacy_review.md) | Re-identification risk and handling by layer |
| [Governance](docs/governance.md) | Step 12: Unity Catalog masks, tags, comments, grant template, lineage; what was executed, inspected and enforced; residual risks |
| [Drift log](docs/drift_log.md) | Observed shifts in the source (DRIFT-001: the 2016→2017 frequency change, measured as mostly a composition effect) |
| [Databricks deployment](docs/databricks_deployment.md) | Run on Free Edition 2026-12-18: evidence, bundle, Lakeflow Job, Auto Loader on a Volume, Free Edition limits, runbook, risk outcomes, troubleshooting |
| [Test validation](docs/test_validation.md) | CI vs Docker real-data runs: exact commands, runtime, results, warnings |
| [Interview notes](docs/interview_notes.md) | How to explain each step |

## Inspiration and credits

The problem framing (claims analytics on a lakehouse) was inspired by the
public Databricks
[smart-claims](https://github.com/databricks-industry-solutions/smart-claims)
solution accelerator. This project shares **no code, data, models or images**
with it. Everything here is original and built on a different, openly
licensed dataset.

## License

Code: [MIT](LICENSE). Data: CC BY 4.0, owned by its authors. See [DATA_LICENSE.md](DATA_LICENSE.md).
