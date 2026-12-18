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
annual period premium after taxes and including expenses, not earned premium. "Policy review queue" (not "fraud
queue"). "Frequency and cost models" (not "fraud model"). Definitions and limits
live in [`metric_definitions.md`](metric_definitions.md).

---

Decisions DD-007 to DD-016 follow from the source profile
([`data_profile.md`](data_profile.md)) and were approved before any
Silver/Gold code was written.

## DD-007 · Claims-history columns stay in Bronze only (leakage)

**Evidence.** `N_claims_history` and `R_Claims_history` have one value per contract,
repeated on every period (0 of 32,923 multi-period contracts vary). In 95.5% of
rows `N_claims_history` ≥ the claims of *all* periods of the contract, later ones
included. They are end-of-data snapshots that contain future outcomes.

**Decision.** Keep both in Bronze for provenance, flag them as leakage-prone in the
data dictionary, and never use them as features. Build strictly lagged features
instead (`prior_*`, from earlier periods of the same contract only). A test must prove
that changing a later period cannot change an earlier period's lagged features.

## DD-008 · Other end-of-data snapshots are Bronze-only (approved)

**Evidence.** `Seniority`, `Max_policies`, `Max_products` and `Payment` ("last payment
method") are also constant across all periods of a contract, although seniority
should grow each year. They are measured once, apparently at the end of observation.

**Decision (approved).** Treat them as potential end-of-data snapshots under the same
look-ahead logic as the claims-history columns: kept in Bronze only, never carried
into Silver features, never used as ML features. `Lapse` (cancellations in the current
year) describes the outcome period and is excluded. `Value_vehicle` is a 31/12/2019
market value (after the data period): excluded from ML features unless a documented
justification is approved; banded for display only.

## DD-009 · Maturity flag and the evaluation population

**Evidence.** Claims per exposure-year by renewal quarter fall from 0.41 (2017Q4) to
0.38, 0.34, 0.22 and 0.06 across 2018Q1–Q4, even after exposure is capped at the data
cut-off. Periods that had not ended by 31/12/2018 show far fewer claims than would
be expected from the exposure alone, which points to claims not yet recorded.
Periods that ended before the cut-off (2017Q3 → 0.41, 2017Q4 → 0.41) do not show the
drop.

**Documentary support.** Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0) report that the database was extracted in 2019
and that recent claims are subject to run-off: their reserves and payments were still
developing. This is consistent with the observed drop.

**Decision.** `is_mature = (Date_next_renewal <= 2018-12-31)`. All 35,815
2018-renewal periods are immature. They stay in every layer, flagged, and are shown
separately (greyed) in dashboards. Model training and evaluation use mature periods
only.

## DD-010 · Lapsed-at-renewal periods have zero exposure

**Evidence.** 14,432 rows have `Date_lapse = Date_last_renewal`. Every one is the
last period of its contract, 99.9% have `Lapse ≥ 1`, and only 0.39% have any claim,
against 18.6% for all rows. They still carry 4.87M euros of premium and 20,681 euros of claim
cost. The pattern fits a contract that was terminated on its renewal date,
so the period did not run. The source does not document this.

**Decision.** Flag `lapsed_at_renewal`, set exposure to 0, and exclude these rows from
exposure-based models and from the **headline** claims ratio. Never delete them: their
premium and claim cost remain in Silver/Gold, and the claims ratio is always also
reported *including* them, side by side.

## DD-011 · Observed frequency drift is reported, not explained away

**Evidence.** Claims per period step down from ~0.66–0.76 (renewals Jan–Oct 2016) to
~0.33–0.46 (renewals from Nov 2016), in every risk type, channel, area and payment
segment. The share of periods with any claim falls (28.3% → 17.8%); average cost per
claiming period barely moves (872 → 824). See [`drift_log.md`](drift_log.md).

**Decision.** Record it as observed drift with no assumed cause. Renewal year is a
*candidate* feature, tested by comparison, not assumed to explain the change.

## DD-012 · Currency and monetary definitions (resolved)

**Source.** Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0).

**Decision.**
- All amounts are in **euros**. The word "euros" is used, not a symbol.
- `Premium` → Silver `annual_premium`: premium **after taxes, including internal and
  external expenses**. Not earned premium. The metric stays named **claims ratio**, never
  loss ratio.
- `Cost_claims_year` → Silver `claims_cost`: **payments plus reserves**, described as an
  incurred-like claim cost, not paid claims.
- The paper's definition of `R_Claims_history` does not change DD-007: Bronze only, no
  ML use.

*History:* until this evidence was supplied, amounts were labelled "monetary units
(currency not stated in source)" (step 3 and 4 documents).

## DD-013 · The claim-type file stays a separate sample table

**Evidence.** It covers 33.5% of contracts with claim cost, has no period column (join
only by `ID` + `Cost_claims_year`, 3 keys ambiguous) and contains 132 exact duplicate
rows.

**Decision.** Land it as its own batch, keep it as a labelled sample table, record the
132 duplicates in reconciliation (removed in Silver), and never join it into the
policy-period fact table.

## DD-014 · Privacy by layer

**Evidence.** Exact birth date + licence date makes 80.7% of contracts unique, and the
exact vehicle attributes alone 53.1%.

**Decision.** Exact personal dates exist only in Bronze/Silver, behind Unity Catalog
column masks. Gold, the API view and dashboards get bands only (age, driving experience,
and vehicle power/value/age). Summary outputs suppress groups with fewer than 10
contracts. Details: [`data_privacy_review.md`](data_privacy_review.md).

## DD-015 · Deterministic renewal-month replay of real records

**Context.** The source is a static file, not a change feed, but the pipeline must show
incremental, date-partitioned loading.

**Decision.** Replay the real rows in chronological renewal-month batches into
`renewal_year=YYYY/renewal_month=MM/` folders. This is a deterministic replay of
historical records, **not** a production CDC feed. Source lines are copied byte for
byte; metadata lives in a sidecar file. Synthetic records are used only inside isolated
tests (CDC deletes, out-of-order events).

## DD-016 · Record-level checks at landing: quarantine vs. reject vs. structural gap

**Decision.**
- **Quarantine** (valid row, fails a business rule; kept with reason codes):
  `START_AFTER_RENEWAL` (68 rows) and `LICENCE_AFTER_RENEWAL` (31 rows); one row has both.
- **Reject** (row cannot be read or placed in a partition: wrong field count, unreadable
  renewal date): none in the real data, but the path exists and is tested.
- **Structural gap, not an error:** `Power = 0` with missing `Type_fuel` (1,764
  motorbike/agricultural rows), missing `Length` (mostly motorbikes) and `N_doors = 0`.
  They are documented, not quarantined.
- Exact duplicate rows are counted and kept at landing; deduplication happens in Silver.

**Observed at landing (step 4).** 23 of the 68 `START_AFTER_RENEWAL` rows fall in the
January 2018 renewal batch, with renewals on 10–16 January. In 18 of those 23 the start
date is exactly **1 day** after the renewal date. Across all 68, the gap is 1–333 days
(median 61). No cause is assumed, and the rule is unchanged. Any tolerance for 1-day
gaps would be a new decision, to be reviewed rather than applied silently.

---

## DD-017 · Bronze: exact strings, audit columns, three-layer idempotency

**Context.** Bronze must keep every source column exactly as delivered, be safe to rerun,
handle files that arrive late or twice, and make schema changes visible.

**Decision.**
- **Engine.** An `availableNow` stream with a checkpoint discovers new landed files:
  Spark's file source locally, Auto Loader (`cloudFiles`) on Databricks. Each
  micro-batch goes to one shared function (`ingest.handle_microbatch`). Files are read as
  `binaryFile`, so Bronze sees the exact bytes landing wrote.
- **Values.** Every source field is stored as the exact source string. Literal `NA` stays
  `"NA"` and an empty field stays `""`. Typing and null conversion happen in Silver. A
  line with the wrong field count is kept whole in `_rescued_data`.
- **Audit columns** on every row: `ingested_at`, `source_file`, `batch_id`,
  `record_origin`, plus lineage (`landing_file`, `landing_line_number`, `source_sha256`,
  `landed_at`, renewal partition).
- **Idempotency.**
  1. The streaming checkpoint skips files already processed.
  2. A `batch_id` already committed to the Delta table is skipped. "Committed" means
     present in the rows or in the commit log's `userMetadata`, which covers 0-row
     batches.
  3. Each append carries Delta's `txnAppId=<table>:<batch_id>`, so Delta itself skips
     a repeated commit.
  A different `batch_id` for a period already in Bronze stops the run.
- **Schema.** Additive columns evolve the table (`mergeSchema`) and are logged. Missing
  or renamed columns stop the run with nothing written.
- **Quarantine** rows go to their own Bronze table with reason codes, never into
  `policy_period_raw`.
- **Reconciliation** recounts the Delta tables (not the checkpoint) against landing.

**Trade-off.** Reading files as binary means Auto Loader's own CSV schema inference and
rescue modes are not used. The schema gate is ours. In return, the local and Databricks
runners share all per-file logic, and Bronze provably stores the bytes landing wrote.

**Found in testing.** Months whose rows were all quarantined (none in the real data; three
in the synthetic fixture) land a header-only file. Recording the `batch_id` only in the
rows would make such a batch look "not done" after a lost checkpoint. Hence the commit
`userMetadata`.

## DD-018 · Where Spark runs: CI and Docker, not the Windows host

**Context.** PySpark 4.3.0 + delta-spark 4.5.0 cannot write Delta tables on the Windows
development host: `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are
unset` (no Hadoop `winutils`). At the start of step 5, Docker Desktop on the host was not responding (its start-up
failed on the `dockerInference` socket; repaired, see below). There was no other
Linux environment (WSL had only the stopped `docker-desktop` distribution).

**Decision.** No change to the engine (DD-003, DD-004). Spark tests skip only where Spark
cannot start. CI and the Docker image set `REQUIRE_SPARK=1`, so there they must run.
A manual workflow (`.github/workflows/realdata.yml`) can produce real-data Bronze
evidence. It downloads the public CC BY 4.0 dataset into the runner (pinned SHA-256),
runs the real-data tests, checks that no data file is tracked, and uploads only the
per-batch count report. **Its first run failed:** Mendeley answered
`403 Forbidden` to the GitHub-hosted runner. No workaround is attempted, so the job is
manual-only.

**Docker repaired (2026-12-16).** The cause was a stale socket file left by a failed
start. The repair:
1. quit all Docker Desktop processes;
2. delete only the stale file `%LOCALAPPDATA%\Docker\run\dockerInference`;
3. start Docker Desktop again (installed per-user under
   `%LOCALAPPDATA%\Programs\DockerDesktop`).

The engine then answered (`docker version`: server 29.6.2). **No factory reset was done,
and no images, containers or volumes were deleted.**

**Status (step 5): real-data Delta ingestion validated in Docker.**
- The `claims-lakehouse` image was built (Python 3.12.16, OpenJDK 17.0.21, PySpark 4.3.0,
  delta-spark 4.5.0) and run with the git-ignored `data/` folder mounted.
- Real-data tests: **7 passed** (4 landing, 3 Bronze). 37 batches; **105,457** rows in
  `bronze.policy_period_raw`; **98** in `bronze.policy_period_quarantine`; **0** rejected;
  105,555 = 105,457 + 98 + 0 balanced; 7,366 claim-type sample rows (132 duplicates kept).
  The second run ingested nothing and gave an identical reconciliation.
- The Spark-free pre-flight that came before is kept as separate evidence. Both are
  recorded in [bronze.md](bronze.md#real-data-status-step-5-delta-write-validated-in-docker).
- The Bronze Delta code also passes all Spark tests on synthetic fixtures in CI.

**Still true.** Spark does not run natively on the Windows host (no `winutils`). Local
Spark work runs in the Docker image. GitHub-hosted runners still get HTTP 403 from the
data source, so CI tests synthetic fixtures only.

**Not done, on purpose.** No unverified Hadoop executables (`winutils`) were downloaded
onto the host, and Docker Desktop was not factory-reset.

## DD-019 · Silver is SQL-first, re-deriving affected contracts

**Context.** Step 6 asks for SQL transformations, idempotent CDC MERGE, and correct
lagged features when batches arrive late or out of order.

**Decision.** Each step is a `.sql` file run in order by a thin Python runner
([silver.md](silver.md#sql-order)). Each run takes only new Bronze batches. All
periods of the contracts they touch are re-derived together with what Silver already
holds, then MERGEd on `contract_id, period_start_date`. The newest landed version
wins (`landed_at`, `batch_id`, line). A row hash makes identical reruns no-ops, and
`silver.batch_log` is written last.

**Why.** Window functions over a whole contract are the simplest correct way to keep
`period_seq` and `prior_*` right when an earlier period arrives late. Re-deriving only
affected contracts keeps runs incremental. Hash-guarded MERGE makes a repeated or
half-finished run harmless.

**Rejected.** Appending derived rows per batch (lags would be wrong after a late
batch). Full rebuild each run (correct, but not incremental, and it hides CDC). A
separate `contract_current` table (the `is_current` filter on the SCD2 dimension gives
the same rows).

## DD-020 · SCD Type 2 on renewal-varying attributes; gaps reported, not filled

**Decision.** Track `annual_premium`, `policies_in_force` and `lapse_count`, the only
contract attributes that change between renewals. A version starts at the first period,
at an attribute change, or after a gap or overlap. `effective_to` is the last covered
period end (open versions: `9999-12-31`). The surrogate key is
`xxhash64(contract_id, effective_from)`, deterministic so reruns keep keys stable.
Affected contracts are rebuilt and the dimension is MERGEd (insert, update, delete
obsolete).

**Why.** Closing a version at its last period end means a coverage hole remains
visible as a hole (with `gap_days_before`), instead of being silently bridged. Profiling found no gaps in the real data
(52,007 consecutive pairs). The rule is tested with a synthetic 59-day gap.

**Consequence.** The premium changes at almost every renewal (unchanged in only 4,710 of
52,007 consecutive pairs), so the dimension has nearly one version per period. That
is the honest history, not a modelling choice.

## DD-021 · Exposure, maturity and lapse flags

**Decision.** `observed_end_date` = period start if the contract lapsed at renewal (lapse
date = period start) or before the period began (DD-022); otherwise the earliest of
period end, a lapse inside the period, and the cut-off 2018-12-31. `exposure_years = days / 365.25`. `is_mature = period_end_date
<= 2018-12-31`, so all 2018 periods are immature (claims still developing when the data
was extracted in 2019).

**Why.** Exposure is the offset of the frequency model (ml_plan.md). A period cannot
count beyond the lapse, beyond the observed window, or at all if it was never in force.

## DD-022 · Lapse date before the period start: zero exposure (approved)

**Observed (real data, Silver profiling).** 404 rows (404 contracts) have
`contract_lapse_date < period_start_date`, by 1–336 days (median 62). All are the
contract's last period; none has claims; their annual premium totals 130,032.57 euros.
The first exposure rule (DD-021) did not cover this case. Under it these rows carried
full exposure (332.24 exposure years in total).

**Decision (approved by the project owner, 2026-12-16).** `exposure_years = 0` for
every period with `lapse_before_period = true`, the same treatment as
`lapsed_at_renewal` (DD-010). `observed_end_date` equals the period start for both.

**Why zero exposure.** Exposure measures time at risk. If the contract had already
lapsed when the period was due to begin, no cover was in force at any point in that
period, so the insurer was never at risk in it. Giving it a full year of exposure would
add risk time that never happened and push claims frequency down. Zero claims in all
404 rows is consistent with that.

**What does not change.**
- All 404 rows stay in `silver.policy_period`. Nothing is deleted.
- Their `annual_premium` (130,032.57 euros in total) and `claims_cost` are kept exactly
  as delivered.
- The `lapse_before_period` flag stays, and the reconciliation reports the group's
  rows, premium, claim cost and exposure.
- Exclusion happens only in metric population definitions
  ([metric_definitions.md](metric_definitions.md)). The headline claims ratio and
  exposure-based model training exclude both zero-exposure groups. Sensitivities show
  the results with and without each group, separately and together.

## DD-023 · Gold: SQL-first star schema, full recompute with hash-guarded MERGE

**Decision.** One fact at the Silver grain (contract × policy period) with keys to seven
dimensions: renewal month, contract (SCD2), vehicle band, driver band, area, channel,
risk type. The contract version is chosen by a range join on `[effective_from,
effective_to)`. A guard query proves that join neither drops nor multiplies periods,
and the runner stops before writing if it does. Gold is recomputed from Silver on every
run. Every table is written with a MERGE that updates only rows whose hash changed and
deletes rows that disappeared.

**Why.** At 105k rows a full recompute is cheap and removes a whole class of incremental
bugs. The MERGE keeps it idempotent: a rerun commits no inserted, updated or deleted rows
(evidence from the Delta history). Static code dimensions carry an `unknown` member
(`-1`), so an unparseable code can never drop a fact row.

**Privacy.** Bands only. No birth date, licence date or whole-year age exists in any Gold
table (tested on every table). The fact and the contract dimension are row-level and
internal. Published numbers come only from the marts and the API view.

**Deferred.** Model outputs on the fact and the policy review queue (with its API view) from
the first table design need the ML step and were not built. Segment marts are
one-dimensional (risk type, area, channel, age band) rather than a cross-tab, which would
mostly produce cells under the suppression threshold.

## DD-024 · Disclosure control: one cell model, complementary suppression, audit gate

**Context.** Groups under 10 contracts must be suppressed, and must not be recoverable
through another aggregate or view.

**Decision.**
1. Every published number is an aggregate over one *cell*. Cells are built once from the
   fact (`04_cells.sql`), and suppression is decided once for all marts. Primary: fewer
   than 10 distinct contracts. Complementary: in each partition whose total can be known,
   hide the smallest further cells until at least two are hidden and they hold at least
   10 contracts together.
2. Marts publish disjoint groups, not overlapping populations. The six sensitivity
   populations are sums of three disjoint components, and a population is published only
   if all its components are. Lapsed-at-renewal and lapse-before-period are split only at
   portfolio level.
3. An audit runs before any mart is written. Each cell is a 0/1 vector over atoms. A
   hidden cell is recoverable by addition and subtraction exactly when its vector is in
   the span of the published vectors plus public totals (portfolio, mature part, sample).
   The audit also checks each partition's hidden union when it is under 10 contracts. Any
   finding stops the run (`DisclosureError`).

**Why.** Cell suppression by itself is known to leak through margins and other tables.
A rank test is a precise, cheap proof for the exact-recovery case at this size.

**Limits.** Interval (bounds) inference is not modelled. The internal row-level tables are
classified `internal` in Unity Catalog with no grants (step 12, DD-033); no analytics
principal exists to test that access is denied.

## DD-025 · The claim-type sample mart stays apart

**Decision.** `mart_claim_type_sample` is built from `silver.claim_type_sample` only. It is
labelled `SAMPLE ONLY` on every row (`is_sample`, `sample_label`), is suppressed like
every other mart, is audited in its own domain, and has no key to the fact. Rows are
the deduplicated sample rows (DD-013), so the row count and the cost total describe the
same rows.


## DD-026 · ML population, chronological split and selection rule

**Decision.** Train and evaluate only on mature, headline (not lapsed at renewal or before
the period), exposure > 0 periods. Train on renewals Nov 2015 – Jun 2017, test on Jul –
Dec 2017; 2018 is scored and flagged immature, never trained on or evaluated. Choose
between baseline (GLM) and challenger (gradient boosting) on a validation slice inside the
training window (fit Nov 2015 – Dec 2016, validate Jan – Jun 2017); the challenger wins
only with a lower validation deviance. The test set is used once, after selection.

**Why.** A random split would let a contract's later period train a model judged on its
earlier one. A pre-fixed rule stops test-set shopping.

**Consequence (observed).** On the test set the full-feature GBM beat the selected GLM;
the GLM stays selected, and both are reported.

## DD-027 · Exposure offset and two-stage expected cost

**Decision.** Frequency: rate target with exposure as sample weight (equivalent to a
log-exposure offset under Poisson loss). Severity: Gamma on cost per claim, periods with
claims only, weighted by claim count. Expected annual cost = frequency × severity; a
Tweedie GLM on pure premium is the reported alternative.

**Why.** Exposure is realized only after a possible lapse, so it is an offset, never a
feature. Two stages keep "how often" and "how much" separately visible.

**Observed.** Severity does not beat the flat average on the test set; the expected cost
is effectively driven by frequency.

## DD-028 · The prior-period claims pattern: caveat, ablation, strata

**Context.** On the real data a period's claims depend almost deterministically on the
previous period's (1.5% of periods claim after a claim-free period, 66% after three or
more claims). The cause is unknown.

**Decision (approved).** Keep the approved features in the main models, lead every
document with the caveat, and do not headline their ranking statistics. Report a
first-class ablation without the prior-claims family, the prior-period count and
`prior_policies_in_force` (which is 0 exactly on first-observed periods, so it would
re-introduce the indicator), with the same split, rule, metrics, calibration and
populations. Report every metric separately for first- and later-observed periods.

**Why.** The features are timing-valid, but their performance is not ordinary pricing
performance; the ablation shows what ordinary rating factors achieve here.

## DD-029 · Scores and review queue in Gold, outside the Gold rebuild

**Decision.** `python -m claims_lakehouse.ml` writes `gold.ml_policy_score`,
`gold.ml_review_queue` (top expected-cost decile per cohort) and
`gold.ml_review_queue_summary` (segments, suppressed with the DD-024 rule). They are not in
`GOLD_TABLES`. Row-level tables carry only the contract id, renewal date and month, model
outputs, flags and model versions: no personal dates, ages or bands.

**Why.** The Step 8 reconciliation evidence and its reproduction test cover the Gold
rebuild; keeping ML outputs separate leaves them unchanged. Bands on a row-level queue
would add quasi-identifiers without helping a reviewer, who can join to the fact under
access control.

**Limits.** The queue is a prioritization list, not a decision. Unity Catalog access
control on row-level tables is limited to classification and no grants (DD-033); the
score and queue tables are not deployed on Databricks (DD-031).

## DD-030 · Databricks deployment: one wheel entry point, objects created by hand, `workspace` catalog

**Status.** Prepared in step 11; run on Databricks Free Edition on 2026-12-18 (fixes in DD-032).

**Decision.** Deploy with a Databricks Asset Bundle (`databricks.yml`,
`resources/claims_pipeline.job.yml`) to a Free Edition workspace in development mode. The
Lakeflow Job is a strict chain `preflight → bronze → silver → gold → verify` of serverless
`python_wheel_task`s that all call one console script, `claims-lakehouse-task <stage>`
(`src/claims_lakehouse/databricks/tasks.py`). Settings come only from job parameters (never
`.env`). The SQL files are synced with the bundle and found through `SQL_DIR`. Schemas and
Volumes are created once by a hand-run SQL script, not as bundle resources. The default
catalog is `workspace`.

**Why.**
- Free Edition is serverless only, so every task needs a serverless environment; a wheel
  task carries the tested package unchanged.
- One entry point keeps the stage code identical to the local runners. The wrapper only
  turns "report not balanced" into a failed task, so later stages never run on bad input.
- `bundle destroy` would drop bundle-managed schemas and Volumes with their data. Creating
  them by hand keeps the job disposable and the data safe.
- Free Edition always has the `workspace` catalog; the documentation does not say whether
  other catalogs can be created. `claims` stays one variable away (`--var catalog=claims`).
- Landing stays local (tested, step 4), and the landed files are uploaded to a Volume by
  hand, so the job never reads the raw source and the bundle never uploads data.

**Trade-offs.** The step 8 two-rebuild reconciliation stays local; on Databricks the
`verify` task runs the per-stage reports and 10 cross-layer checks instead. Several
serverless behaviours that Bronze relies on are undocumented or preview-gated; they are
listed as risks R1 to R8 in [the deployment guide](databricks_deployment.md#open-risks-to-check-on-the-first-run)
and are to be confirmed on the first run, not assumed.

## DD-031 · ML stays out of the Databricks job until it is adapted

**Decision.** The job stops at Gold. The step 9 ML workflow is not a task.

**Why.** It logs to a local SQLite MLflow store and registry; Unity Catalog's registry needs
three-level names and model signatures; the serverless package versions differ from the
validated local ones; and it is not documented whether Unity Catalog model registration
works from serverless job compute. Running it unchanged would fail, or produce results
that were never validated. A proposal is in
[the deployment guide](databricks_deployment.md#ml-on-databricks-not-included-yet). It needs
approval, and its results would have to be compared with the local evaluation before being
reported.

## DD-032 · Bronze table checks compare by value; each deployed wheel gets a unique version

**Context.** The first Databricks runs (2026-12-18) failed in `bronze`, in the quarantine
stream only, with `no _batch.json`. The error showed the worker looking for
`quarantine/policy_period/.../_batch.json`, the path used for ordinary tables. On serverless,
`foreachBatch` runs in a separate Python process that receives a pickled copy of the
`BronzeTable` object, so `table is POLICY_PERIOD_QUARANTINE` was always false there. Locally
the function runs in the same process, which is why no local test caught it.

**Decision.**

- Table checks in `bronze/ingest.py` and `bronze/plan.py` use `==` (`BronzeTable` is a frozen
  dataclass, so equality is by value) instead of `is`. A test runs `task_for_file` with a
  pickled copy of the quarantine table; it fails with `is` and passes with `==`.
- The bundle's wheel artifact sets `dynamic_version: true`, so every deploy uploads a wheel
  with a unique version (`0.1.0+<timestamp>`) and serverless never reuses a cached install of
  an older build at the same path.

**Trade-offs.** None for the pipeline: the logic, checks and results are unchanged. Runs 2 to 4
tested a wrong first diagnosis (a file-access sandbox); those workarounds were removed,
not kept. The Bronze task's `files_ingested` count is filled inside
the `foreachBatch` process and reads 0 on Databricks (risk R1); Bronze idempotency there is
shown by row counts and Delta history instead.

## DD-033 · Governance: masks on the restricted dates, grants as a template in a one-user workspace

**Context.** Step 12 applies Unity Catalog governance on Databricks Free Edition. The
workspace has one user, no service principals and no account groups; Unity Catalog refuses
grants to the workspace system groups (`UC_SYSTEM_WORKSPACE_GROUP_PERMISSION_UNSUPPORTED`).
The job runs as the owner and must read the exact dates to derive Silver ages.

**Decision.**

- Column mask `governance.mask_exact_date` on `restricted.policyholder_dates.birth_date` and
  `.licence_date`, returning the date to members of a parameterized reader group and NULL to
  everyone else. Deployed with `admins`, the only group, which contains the job identity.
  `preflight` fails the run if its identity would be masked.
- Every table, schema and Volume classified with a governed tag (`claims_classification`:
  restricted / internal / published) and commented; personal-data columns tagged
  (`claims_personal_data` plus system `class.*` tags). The classification is tested to cover
  every table the pipeline creates.
- Grants as a least-privilege template (`SELECT` on the six published Gold tables only),
  applied only when a real principal is given; the runner refuses system groups and
  account-wide principals. In this workspace nothing is granted.
- Evidence separates executed, inspected and enforced; enforcement is claimed only where a
  query result showed it.

**Trade-offs.** Bronze and the raw Volume keep unmasked exact dates, protected only by
ownership; masking them would not stop the owner and would block Bronze time travel. The
mask cannot be tested against a non-member without a second user. Admins can read and
unmask everything. Details: [governance](governance.md).
