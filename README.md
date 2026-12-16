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
    B -->|replay by renewal month| C[Landing zone<br/>local / UC Volume / S3<br/>dt=YYYY-MM]
    C -.->|optional| L[AWS Lambda<br/>file validator]
    C -->|Auto Loader<br/>incremental| D[Bronze<br/>source columns + audit cols]
    D -->|validation rules| Q[Quarantine<br/>failure_reason]
    D -->|SQL: clean, MERGE, SCD2| E[Silver<br/>policy periods, policy history]
    E -->|SQL: star schema + marts| F[Gold<br/>facts, dims, marts]
    F --> M[ML: frequency + cost models<br/>MLflow tracking + registry]
    M -->|batch scores, actual vs expected| F
    F --> G[Databricks SQL dashboard<br/>+ review-queue API view]
    F --> S[Snowflake<br/>load scripts + policies]
```

## Skills coverage and status

| # | Skill | Evidence (files / features) | Status |
|---|---|---|---|
| 1 | SQL | Silver/Gold `.sql` transformations, star-schema DDL, claims-ratio and frequency/severity queries | Planned |
| 2 | Python | Download + checksum verification, PySpark ingest, data-quality checks, ML, pytest | In progress (project skeleton, tests) |
| 3 | AWS | Terraform S3 + least-privilege IAM, Lambda file validator, env-var config | Planned |
| 4 | Data pipelines | Lakeflow Job with dependencies/retries/alerts, incremental replay, idempotent reruns | Planned |
| 5 | Databricks | Delta medallion, Unity Catalog names, Auto Loader, Asset Bundle, SQL dashboard | Planned |
| 6 | AI / ML | Frequency (Poisson) and annual cost (Tweedie) models, time-based split, MLflow, drift check | Planned |
| 7 | Data quality | Quarantine with reasons, dedup, CDC MERGE, SCD2 history, reconciliation report | Planned |
| 8 | Snowflake | Gold export, stage + `COPY INTO`, masking and row-access policies | Planned |
| 9 | Data governance | UC column masks, row filters, tags, grants, privacy review, audit columns | In progress (data license, raw data excluded from git) |
| 10 | BI | Claims-ratio, frequency/severity and review-queue marts, dashboard, saved queries | Planned |
| + | Engineering | CI (ruff, sqlfluff, pytest), pinned Docker runtime, ERD, Terraform | In progress (CI, Docker) |

## Data

- **Source:** Lledó, J., & Pavía, J. M. (2024). *Dataset of an actual motor
  vehicle insurance portfolio* (Version 2). Mendeley Data.
  https://doi.org/10.17632/5cxyb5fp4f.2 — licensed
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Changes:** records are replayed in time order, standardized, validated,
  aggregated, modelled, and personal date fields are masked or banded. Full
  details in [`DATA_LICENSE.md`](DATA_LICENSE.md).
- **No endorsement:** the dataset authors have not reviewed or endorsed this project.
- **Not redistributed:** raw data is downloaded at run time and never committed.
- **Scope of results:** a single Spanish motor portfolio, 2015–2018. Results
  do not generalize to other markets, products or periods.
- **Synthetic fixtures:** small hand-written records under
  `tests/fixtures/synthetic/` are used **only** in tests for behaviours the
  source cannot show (for example CDC deletes). They never enter pipeline tables.

## Running it

Prerequisites: Git and Docker. Full run instructions are added as each
pipeline stage lands.

```bash
docker build -t claims-lakehouse .
docker run --rm claims-lakehouse            # runs the test suite
```

## Design decisions

See [`docs/design_decisions.md`](docs/design_decisions.md).

## Inspiration and credits

The problem framing (claims analytics on a lakehouse) was inspired by the
public Databricks
[smart-claims](https://github.com/databricks-industry-solutions/smart-claims)
solution accelerator. This project shares **no code, data, models or images**
with it. Everything here is original and built on a different, openly
licensed dataset.

## License

Code: [MIT](LICENSE). Data: CC BY 4.0, owned by its authors. See [DATA_LICENSE.md](DATA_LICENSE.md).
