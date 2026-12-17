# Insurance Claims Lakehouse

An end-to-end insurance claims analytics platform built on a **real, anonymized
motor insurance portfolio** (105,555 policy-period records as published,
Spain, 2015–2018).
It ingests the portfolio incrementally into a Delta Lake medallion architecture,
tracks policy history over renewals, computes claims-ratio, frequency and
severity marts in SQL, trains claims frequency and annual cost models with
MLflow, and serves dashboard-ready Gold tables plus a policy review queue,
with data-quality controls and privacy governance throughout.

It runs three ways from one codebase: **locally in Docker**, on **Databricks
Free Edition** (serverless), and with an optional **AWS** landing zone.
**Snowflake** load scripts reproduce the Gold marts in a second warehouse.

> **Status: under construction.** Built in small, reviewable steps. The table
> below shows what exists today. Numbers will only appear in this README
> once they come from an actual run.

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
| 2 | Python | Download + checksum verification, PySpark ingest, data-quality checks, ML, pytest | In progress: verified download, source profiling, env-var config, landing/replay, Bronze, Silver and Gold packages, a linear-algebra disclosure audit, 167 tests (the 18 real-data tests need the downloaded data and run in the Docker image; all 167 passed there) |
| 3 | AWS | Terraform S3 + least-privilege IAM, Lambda file validator, env-var config | Planned |
| 4 | Data pipelines | Lakeflow Job with dependencies/retries/alerts, incremental replay, idempotent reruns | In progress. **Done:** renewal-month replay with idempotent batches and ledger ([`land`](src/claims_lakehouse/land)); Bronze, a checkpointed `availableNow` ingestion with three-layer idempotency ([`bronze`](src/claims_lakehouse/bronze)); **real-data Bronze Delta ingestion validated in Docker**: 7/7 real-data tests, 37 batches, 105,457 rows in Bronze + 98 in quarantine + 0 rejected = 105,555, every batch balanced, rerun ingested nothing ([evidence](docs/bronze.md#real-data-status-step-5-delta-write-validated-in-docker)); Spark/Delta tests passing in CI on synthetic fixtures (37, Bronze and Silver); **Silver** incremental CDC on the real data in Docker: 105,457 Bronze rows → 105,457 Silver rows, 0 parse errors, balanced, rerun a no-op ([evidence](docs/silver.md#real-data-results-docker)); **Gold** rebuilt from Silver with hash-guarded MERGEs: 105,457 fact rows, rerun commits 0 inserted / updated / deleted rows in all 14 tables ([evidence](docs/gold.md#real-data-results-docker)). **Not started:** orchestration (Lakeflow Job) |
| 5 | Databricks | Delta medallion, Unity Catalog names, Auto Loader, Asset Bundle, SQL dashboard | In progress. **Done:** Bronze, Silver and Gold Delta tables named `claims.bronze.*` / `claims.silver.*` / `claims.gold.*`, written with Delta Lake OSS (real data, in Docker) and tested in CI, including Delta `MERGE`. **Not yet deployed or tested on Databricks:** the Auto Loader entry point (written only) and Unity Catalog (not configured) |
| 6 | AI / ML | Frequency (Poisson) and annual cost (Tweedie) models, time-based split, MLflow, drift check | Planned ([feature and target plan](docs/ml_plan.md)). Prepared in Silver: exposure offset, maturity flag, leakage-safe lagged features with a property test, feature allow-list in code. No model trained |
| 7 | Data quality | Quarantine with reasons, dedup, CDC MERGE, SCD2 history, reconciliation report | In progress: quarantine with reason codes, reject path, duplicate counts, batch-level reconciliation at landing; landing→Bronze reconciliation recounted from the Delta tables (balanced on the real data), rescued malformed lines, schema drift gate; **Silver:** strict parsing with retained parse-failure flags and a parse-error table, CDC `MERGE` (late, duplicate and stale batches tested), SCD2 history with continuity checks, claim-type sample dedup (7,366 → 7,234), Bronze→Silver reconciliation (balanced). 404 periods whose contract lapsed before the period began get zero exposure but keep their premium and claim cost; metric populations exclude them explicitly ([DD-022](docs/design_decisions.md#dd-022--lapse-date-before-the-period-start-zero-exposure-approved)); **Gold:** fact reconciles to Silver (rows, premium, claim cost, claims, exposure), SCD2 join guard, 15 mart cross-foot checks and 12 sensitivity ties to Silver, all passing on the real data; **end-to-end reconciliation** source → landing → Bronze → Silver → Gold with rows, euros and exposure at every stage, per-batch balance, idempotency at every layer, SCD2 and leakage checks, and a reviewer gate table generated from aggregate-only evidence ([report](docs/reconciliation.md)) |
| 8 | Snowflake | Gold export, stage + `COPY INTO`, masking and row-access policies | Planned |
| 9 | Data governance | UC column masks, row filters, tags, grants, privacy review, audit columns | In progress: [privacy review](docs/data_privacy_review.md), raw data excluded from git, `record_origin` guard keeping synthetic data out of pipeline tables, audit and lineage columns on every Bronze row; exact birth/licence dates split into `restricted.policyholder_dates` (Silver `policy_period` holds ages only); **Gold:** bands only (no dates or whole-year ages in any Gold table, tested), groups under 10 contracts suppressed with complementary suppression and a pre-publication audit that no hidden group is recoverable ([DD-024](docs/design_decisions.md#dd-024--disclosure-control-one-cell-model-complementary-suppression-audit-gate)). **Not configured:** Unity Catalog masks, grants, tags |
| 10 | BI | Claims-ratio, frequency/severity and review-queue marts, dashboard, saved queries | In progress. **Done:** dashboard-ready Gold marts (portfolio by renewal month, risk type / area / channel / age-band segments, lapse and retention, metric sensitivity, labelled claim-type sample) and a documented API-ready view contract ([docs](docs/gold.md#api-ready-view)). **Not built:** dashboard, saved queries, API server, review-queue mart (needs the ML step) |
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

Outputs land under `data/landing/` (git-ignored). The batch ledger and reconciliation
files are in `data/landing/_control/`. The landing layout is described in
[`docs/table_design.md`](docs/table_design.md#raw-landing-step-4-implemented).

Docker (pinned Spark/Delta runtime: Python 3.12, Java 17, PySpark 4.3.0, delta-spark 4.5.0):

```powershell
docker build -t claims-lakehouse .
docker run --rm claims-lakehouse pytest -q -rs                                          # synthetic tests, Spark required
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -m realdata   # real-data tests (data/ mounted, not copied)
```

## Documentation

| Document | Contents |
|---|---|
| [Design decisions](docs/design_decisions.md) | DD-001 to DD-025: what was decided, why, and the trade-offs |
| [Data dictionary](docs/data_dictionary.md) | Every column by layer, with leakage, look-ahead and privacy flags |
| [Metric definitions](docs/metric_definitions.md) | Claims ratio (headline and all), exposure, frequency, severity, review queue |
| [ML plan](docs/ml_plan.md) | Targets, features, exclusions, time split, leakage checks |
| [Table design](docs/table_design.md) | Landing, Bronze, Silver and Gold tables |
| [Bronze](docs/bronze.md) | Bronze schema, `NA` handling, idempotency, schema drift, local Delta OSS vs. Databricks Auto Loader |
| [Silver](docs/silver.md) | Parsing rules, CDC `MERGE`, SCD Type 2, exposure and maturity, leakage-safe lags, reconciliation and real-data results |
| [Reconciliation](docs/reconciliation.md) | End-to-end source → Gold reconciliation, reviewer gate table, batch balance, idempotency, SCD2, leakage and privacy checks, reproduction commands |
| [Gold](docs/gold.md) | Star schema and ERD, marts, metric populations, small-group suppression and audit, API-ready view contract, reconciliation and real-data results |
| [Data profile](docs/data_profile.md) | Aggregate facts about the source |
| [Privacy review](docs/data_privacy_review.md) | Re-identification risk and handling by layer |
| [Drift log](docs/drift_log.md) | Observed shifts in the source (DRIFT-001: 2016→2017 frequency step) |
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
