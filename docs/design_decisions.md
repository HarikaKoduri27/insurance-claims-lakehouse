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
