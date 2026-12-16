# Design decisions

Short records of the choices that shape this project: the context, the
decision, and what was traded away. New entries are added as steps land.

---

## DD-001 · Real portfolio data instead of synthetic business records

**Context.** Portfolio projects often generate fake claims, which makes every
metric meaningless. An openly licensed, anonymized real motor portfolio exists
(Mendeley Data, CC BY 4.0, 105,555 policy-period rows).

**Decision.** Use the real dataset as the only source of business records.
Synthetic data is allowed only as small test fixtures for behaviours the source
cannot show (CDC deletes, out-of-order updates, some quarantine cases), stored in
`tests/fixtures/synthetic/` and never loaded into pipeline tables.

**Trade-off.** The data is one row per policy per annual period, not one row
per claim. Metrics are therefore policy-period level (claims ratio, frequency,
annual cost), and there are no fraud labels, so no fraud model is built.

---

## DD-002 · Download at run time; never commit raw data

**Context.** CC BY 4.0 would allow redistribution, but the data contains birth
and driving-licence dates that need a privacy review first.

**Decision.** A script downloads the files and verifies them against the SHA-256
hashes published by Mendeley Data, recording row counts in a manifest. `data/` is
git-ignored, and a test fails CI if any data file is ever tracked.

**Trade-off.** Running the project needs network access to Mendeley Data. In
return the pipeline is reproducible, and the inputs can be checked.

---

## DD-003 · One codebase, three run targets

**Context.** Reviewers may not have Databricks or AWS accounts, and the pipeline
must run on Databricks Free Edition (serverless only).

**Decision.** Pipeline logic is a Python package plus parameterized `.sql`
files. Environment variables (`RUN_TARGET`, `STORAGE`) select local Docker,
Databricks, or an S3 landing zone. Spark is an optional dependency so Databricks
keeps its own runtime.

**Trade-off.** Some Databricks-only features (Unity Catalog masks, row filters,
real Auto Loader) cannot run locally. Locally they are covered by scripts and an
open-source equivalent (Spark file stream with `availableNow` + checkpoint).

---

## DD-004 · Pinned Docker runtime for local runs

**Context.** Spark 4.x supports Java 17/21 and specific Python versions, and on
Windows needs extra Hadoop binaries. Host machines vary.

**Decision.** A Docker image pins Python 3.12, Java 17, PySpark 4.3.0 and
delta-spark 4.5.0 (the newest pair that declares compatibility). CI uses the same
versions.

**Trade-off.** Docker is a prerequisite for local runs. In return the local
pipeline and CI behave identically.

---

## DD-005 · Lakeflow Jobs rather than a declarative pipeline

**Context.** Databricks declarative pipelines (formerly DLT) handle MERGE and
expectations for you, but they cannot run outside Databricks.

**Decision.** Orchestrate with a Lakeflow Job defined in a Databricks Asset Bundle;
write MERGE, SCD2 and data-quality logic explicitly in SQL/PySpark.

**Trade-off.** More code to own and test, but it runs locally and in CI, and every
transformation is visible and explainable.

---

## DD-006 · Honest naming of metrics and models

**Decision.** "Claims ratio" (not "loss ratio"), because the source premium is the
annual period premium, not earned premium. "Policy review queue" (not "fraud
queue"). "Frequency and cost models" (not "fraud model"). Definitions and limits
live in `docs/metric_definitions.md` (added with the Gold layer).
