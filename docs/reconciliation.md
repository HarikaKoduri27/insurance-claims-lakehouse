# End-to-end reconciliation (step 8)

This report reconciles the whole pipeline, **source file → landing → Bronze → Silver →
Gold**, on the real portfolio (DOI 10.17632/5cxyb5fp4f.2).

**No number in the tables below is typed by hand.** Each block between `BEGIN GENERATED`
and `END GENERATED` is rendered from
[`docs/evidence/reconciliation_summary.json`](evidence/reconciliation_summary.json).
That file is produced by `python -m claims_lakehouse.reconcile build`, which:
1. runs the pipeline from the verified raw files in an empty work directory;
2. runs it a second time to measure idempotency;
3. reads every layer's own reconciliation report and the Delta tables.

A test checks that this report matches the evidence file. A real-data test rebuilds the
evidence from scratch and checks that it reproduces the committed file exactly.

**Scope.** Everything here was executed locally and in Docker with Delta Lake OSS.
Nothing is deployed. Databricks, Unity Catalog and Auto Loader controls are listed as
**NOT IMPLEMENTED**.

## Reviewer gates

`G` gates are computed from pipeline outputs by the evidence build. `T` gates record lint
and test runs (`reconcile attest`). A gate is PASS only if the check was executed and
its condition held.

<!-- BEGIN GENERATED: gates -->
**21 PASS · 0 FAIL · 3 NOT IMPLEMENTED**

| # | Check | Expected | Actual | Status | Evidence |
|---|---|---|---|---|---|
| G01 | Source → landing | source = landed + quarantined + rejected (rows and €) | 105,555 = 105,457 + 98 + 0; € ties: yes; SHA-256 = manifest: yes | **PASS** | landing/_control/reconciliation_summary.json |
| G02 | Landing → Bronze | Bronze = landed; Bronze quarantine = landing quarantine; € equal | 105,457 = 105,457; 98 = 98; € ties: yes | **PASS** | lakehouse/_control/bronze_reconciliation.json |
| G03 | Bronze → Silver | Silver = Bronze − superseded − parse errors; € equal when both are 0 | 105,457 = 105,457 − 0 − 0; € ties: yes | **PASS** | lakehouse/_control/silver_reconciliation.json |
| G04 | Silver → Gold fact | rows, keys, premium, claim cost, exposure equal; no orphan keys | 105,457 rows; € and exposure equal: yes; orphan keys 0 | **PASS** | lakehouse/_control/gold_reconciliation.json |
| G05 | Premium and claim-cost cross-foot | source € = Gold fact € + quarantined €; headline + zero-exposure groups = all periods; every mart ties | chain ties: yes; populations tie: yes; mart cross-foot 15/15 | **PASS** | docs/evidence/reconciliation_summary.json (stages, populations) |
| G06 | Exposure cross-foot | Silver = Gold fact = headline population; zero-exposure groups carry 0 | 73,944.99 = 73,944.99 = 73,944.99; zero-exposure rows with exposure: 0 | **PASS** | lakehouse/_control/silver_reconciliation.json, gold_reconciliation.json |
| G07 | Batch balance (every renewal month) | 37/37 balanced at every layer | 37/37 | **PASS** | landing reconciliation.csv, bronze/silver by-batch CSVs |
| G08 | Idempotency: landing | rerun lands nothing; files and ledger unchanged | already landed: 37; files unchanged: yes | **PASS** | rerun in the evidence build |
| G09 | Idempotency: Bronze | rerun ingests nothing; Delta versions unchanged | files ingested: 0; versions unchanged: yes | **PASS** | rerun in the evidence build |
| G10 | Idempotency: Silver | rerun merges no batch; 0 rows inserted/updated/deleted | batches 0; rows changed 0 | **PASS** | Delta history operation metrics |
| G11 | Idempotency: Gold | 0 rows inserted/updated/deleted in every table | rows changed 0 across 14 tables | **PASS** | Delta history operation metrics |
| G12 | SCD2 integrity | no overlaps; one current version per contract; one version per fact row | overlaps 0; current 53,450 = contracts 53,450; fact rows without exactly one version 0 | **PASS** | sql/reconcile/90_e2e_checks.sql |
| G13 | Future-claim leakage controls | prior_* use only earlier periods; allow-list excludes targets and snapshots | mismatches 0 of 105,457; overlaps 0: yes | **PASS** | sql/reconcile/90_e2e_checks.sql; silver/features.py |
| G14 | Privacy: restricted dates, bands downstream | exact dates only in restricted; no dates or ages in Gold | Silver date columns 0; Gold date/age columns 0 in 14 tables | **PASS** | Delta table schemas |
| G15 | Small-group suppression | no published cell under 10 contracts; none recoverable | smallest published 18; suppressed 3 + 3 complementary; recoverable 0: yes | **PASS** | gold/disclosure.py audit; gold_reconciliation.json |
| G16 | Claim-type sample separation | own lineage; duplicates removed only in Silver; never in the fact | 7,366 → 7,234 (−132); fact columns from sample 0 | **PASS** | claim_type_sample stages |
| G17 | Zero-exposure and immature treatment (DD-022) | zero exposure = lapsed at renewal + lapse before period; immature = 2018 only | 14,835 = 14,431 + 404; immature outside 2018: 0 | **PASS** | silver/gold reconciliation |
| G18 | Unity Catalog grants, column masks, row filters and tags | Configured and tested in a Databricks workspace | Not configured: tables use UC-style names only | **NOT IMPLEMENTED** | docs/data_privacy_review.md |
| G19 | Auto Loader ingestion on Databricks | Bronze ingestion run with cloudFiles in a workspace | Entry point written (bronze/autoloader.py), never run on Databricks | **NOT IMPLEMENTED** | docs/bronze.md |
| G20 | Databricks deployment and job orchestration | Asset Bundle deployed; Lakeflow Job with retries and alerts | Not built; the pipeline runs locally and in Docker only | **NOT IMPLEMENTED** | README.md status table |
| T01 | CI: GitHub Actions (lint + synthetic suite, Spark required) | success | success: 174 passed, 34 skipped (commit 10e2e74) | **PASS** | https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/49983105623 |
| T02 | Tests: Docker full suite incl. real data | 0 failed, 0 errors | 208 passed, 0 skipped, 0 failed, 0 errors | **PASS** | pytest --junitxml (Docker full suite incl. real data) |
| T03 | Ruff lint + format | exit 0 / exit 0 | exit 0 / exit 0 | **PASS** | ruff check . ; ruff format --check . |
| T04 | SQLFluff lint (databricks dialect) | exit 0 | exit 0 | **PASS** | sqlfluff lint sql/ |
<!-- END GENERATED: gates -->

## Source → Gold: rows, euros and exposure

Exposure in years exists only from Silver on: it is derived there from the period dates
and lapse dates. Euro totals are summed from the files and tables themselves (decimal
arithmetic, no rounding before the sum).

<!-- BEGIN GENERATED: stages -->
| Stage | Rows | Premium € | Claim cost € | Exposure (years) | Difference to previous stage and explanation |
|---|---|---|---|---|---|
| Source file | 105,555 | 33,344,038.88 | 16,208,741.37 | – | Verified against the SHA-256 manifest. Exposure does not exist yet (derived in Silver) |
| Landing: landed | 105,457 | 33,318,874.23 | 16,186,963.79 | – | −98 rows quarantined with reason codes, a row can carry several (LICENCE_AFTER_RENEWAL 31, START_AFTER_RENEWAL 68); 0 unreadable rows rejected. Not lost: kept in the quarantine files |
| Landing: quarantined | 98 | 25,164.65 | 21,777.58 | – | Landed + quarantined = source, for rows and money |
| Bronze: policy_period_raw | 105,457 | 33,318,874.23 | 16,186,963.79 | – | Equal to landed (raw strings cast for the totals) |
| Bronze: policy_period_quarantine | 98 | 25,164.65 | 21,777.58 | – | Equal to the landing quarantine; never enters Silver |
| Silver: policy_period | 105,457 | 33,318,874.23 | 16,186,963.79 | 73,944.99 | 0 superseded CDC versions, 0 parse errors. Exposure derived here (DD-022: zero for lapsed-at-renewal and lapse-before-period) |
| Gold: fact_policy_period | 105,457 | 33,318,874.23 | 16,186,963.79 | 73,944.99 | Equal to Silver: no row dropped or multiplied by the SCD2 join |
| Gold: headline metric population | 90,622 | 28,315,897.24 | 16,166,282.56 | 73,944.99 | Metric-population exclusion, not data loss: 14,835 zero-exposure periods (14,431 lapsed at renewal + 404 lapse before period) stay in the fact with their premium and cost (see populations) |
<!-- END GENERATED: stages -->

### Why counts and totals differ, and why none of it is data loss

| Difference | Kind | Where it is accounted for |
|---|---|---|
| Source → landed: quarantined policy periods | **Row-level quality rejection.** Rows break a date rule (for example the contract start is after the renewal). Kept byte-for-byte in quarantine files with reason codes, and loaded to `bronze.policy_period_quarantine` | Landing and Bronze quarantine rows; their premium and cost are shown separately, and landed + quarantined = source for rows *and* euros |
| Unreadable rows (rejected) | Row-level rejection | 0 on the real data |
| Bronze → Silver: superseded CDC versions, parse errors | Row-level curation | 0 and 0 on the real data. The equation `Bronze = Silver + superseded + parse errors` is checked |
| Silver → Gold fact | None | Equal rows, keys, euros and exposure. The SCD2 join is proven not to drop or multiply rows |
| Fact → headline metric population | **Metric-population exclusion, not deletion** | Zero-exposure periods (lapsed at renewal, lapse before period; DD-022) stay in the fact and in every mart's `zero_exposure_*` columns with their premium and cost. The six approved populations are reported side by side |
| Immature 2018 periods | **Maturity split, not exclusion** | Kept everywhere and flagged `immature`. The `mature` scope reports them separately; no mart mixes the two |
| Claim-type sample duplicates | **Row-level curation of a separate dataset** | Exact duplicate rows removed in Silver (DD-013); `source_row_count` keeps the multiplicity |
| Gold suppression | **Privacy suppression, not deletion** | Values of groups under 10 contracts (and their complements) are NULL in the published marts. Suppressed raw totals are still counted in every cross-foot |

## Metric populations (approved definitions, DD-022)

Claims ratio = claim cost / annual premium. The premium is after taxes and includes
internal and external expenses: it is **not earned premium**. Frequency = claims /
exposure-years. All amounts are euros. Headline = all periods except the two zero-exposure
groups. Their premium and cost are reported, never deleted. Every row below ties to the
Silver sensitivity totals.

<!-- BEGIN GENERATED: populations -->
| Scope | Population | Periods | Premium € | Claim cost € | Claims | Exposure | Claims ratio | Frequency | Ties to Silver |
|---|---|---|---|---|---|---|---|---|---|
| all | headline_excl_both | 90,622 | 28,315,897.24 | 16,166,282.56 | 41,535 | 73,944.99 | 0.5709 | 0.5617 | yes |
| all | excl_lapsed_at_renewal | 91,026 | 28,445,929.81 | 16,166,282.56 | 41,535 | 73,944.99 | 0.5683 | 0.5617 | yes |
| all | excl_lapse_before_period | 105,053 | 33,188,841.66 | 16,186,963.79 | 41,610 | 73,944.99 | 0.4877 | 0.5627 | yes |
| all | all_periods | 105,457 | 33,318,874.23 | 16,186,963.79 | 41,610 | 73,944.99 | 0.4858 | 0.5627 | yes |
| all | only_lapsed_at_renewal | 14,431 | 4,872,944.42 | 20,681.23 | 75 | 0.00 | 0.0042 | – | yes |
| all | only_lapse_before_period | 404 | 130,032.57 | 0.00 | 0 | 0.00 | 0.0000 | – | yes |
| mature | headline_excl_both | 58,940 | 18,554,239.43 | 13,871,078.37 | 36,433 | 57,496.33 | 0.7476 | 0.6337 | yes |
| mature | excl_lapsed_at_renewal | 59,230 | 18,645,403.85 | 13,871,078.37 | 36,433 | 57,496.33 | 0.7439 | 0.6337 | yes |
| mature | excl_lapse_before_period | 69,399 | 22,073,963.56 | 13,875,596.69 | 36,471 | 57,496.33 | 0.6286 | 0.6343 | yes |
| mature | all_periods | 69,689 | 22,165,127.98 | 13,875,596.69 | 36,471 | 57,496.33 | 0.6260 | 0.6343 | yes |
| mature | only_lapsed_at_renewal | 10,459 | 3,519,724.13 | 4,518.32 | 38 | 0.00 | 0.0013 | – | yes |
| mature | only_lapse_before_period | 290 | 91,164.42 | 0.00 | 0 | 0.00 | 0.0000 | – | yes |
<!-- END GENERATED: populations -->

## Claim-type sample (separate dataset)

The sample is a partial extract published with the dataset. It has its own lineage and
is never joined to the policy-period fact. Its Gold mart is labelled `SAMPLE ONLY`.

<!-- BEGIN GENERATED: sample -->
| Stage | Rows | Cost by type € | Explanation |
|---|---|---|---|
| Source file | 7,366 | 4,300,951.67 | Separate partial extract published with the dataset |
| Landing | 7,366 | 4,300,951.67 | Byte-identical; 132 exact duplicate rows kept and counted |
| Bronze: claim_type_sample_raw | 7,366 | 4,300,951.67 | Equal to landing |
| Silver: claim_type_sample | 7,234 | 4,285,101.36 | −132 exact duplicates removed (DD-013); source_row_count keeps the multiplicity |
| Gold: mart_claim_type_sample | 7,234 | 4,285,101.36 | 7,196 rows published + 38 in suppressed claim types; labelled SAMPLE ONLY, no key to the fact |
<!-- END GENERATED: sample -->

## Batch-level reconciliation

One batch per renewal month. A batch is balanced when:
- source rows = landed + quarantined;
- Bronze = landed, and Bronze quarantine = quarantined;
- Silver + parse errors = Bronze.

The same per-batch checks are written by each layer to
`landing/_control/reconciliation.csv`, `lakehouse/_control/bronze_reconciliation.csv` and
`lakehouse/_control/silver_reconciliation_by_batch.csv` (gitignored run outputs).

<!-- BEGIN GENERATED: batches -->
**37/37 batches balanced** at every layer (source = landed + quarantined; Bronze = landed; Bronze quarantine = quarantined; Silver + parse errors = Bronze).

| Renewal month | Source | Landed | Quarantined | Bronze | Bronze quarantine | Silver | Parse errors | Balanced |
|---|---|---|---|---|---|---|---|---|
| 2015-11 | 2,091 | 2,090 | 1 | 2,090 | 1 | 2,090 | 0 | yes |
| 2015-12 | 2,468 | 2,465 | 3 | 2,465 | 3 | 2,465 | 0 | yes |
| 2016-01 | 2,338 | 2,336 | 2 | 2,336 | 2 | 2,336 | 0 | yes |
| 2016-02 | 2,394 | 2,391 | 3 | 2,391 | 3 | 2,391 | 0 | yes |
| 2016-03 | 2,658 | 2,655 | 3 | 2,655 | 3 | 2,655 | 0 | yes |
| 2016-04 | 2,650 | 2,647 | 3 | 2,647 | 3 | 2,647 | 0 | yes |
| 2016-05 | 2,660 | 2,659 | 1 | 2,659 | 1 | 2,659 | 0 | yes |
| 2016-06 | 2,904 | 2,903 | 1 | 2,903 | 1 | 2,903 | 0 | yes |
| 2016-07 | 3,309 | 3,307 | 2 | 3,307 | 2 | 3,307 | 0 | yes |
| 2016-08 | 2,375 | 2,373 | 2 | 2,373 | 2 | 2,373 | 0 | yes |
| 2016-09 | 2,627 | 2,627 | 0 | 2,627 | 0 | 2,627 | 0 | yes |
| 2016-10 | 2,769 | 2,767 | 2 | 2,767 | 2 | 2,767 | 0 | yes |
| 2016-11 | 2,373 | 2,371 | 2 | 2,371 | 2 | 2,371 | 0 | yes |
| 2016-12 | 2,371 | 2,371 | 0 | 2,371 | 0 | 2,371 | 0 | yes |
| 2017-01 | 2,313 | 2,310 | 3 | 2,310 | 3 | 2,310 | 0 | yes |
| 2017-02 | 2,438 | 2,436 | 2 | 2,436 | 2 | 2,436 | 0 | yes |
| 2017-03 | 2,760 | 2,760 | 0 | 2,760 | 0 | 2,760 | 0 | yes |
| 2017-04 | 2,584 | 2,583 | 1 | 2,583 | 1 | 2,583 | 0 | yes |
| 2017-05 | 2,836 | 2,835 | 1 | 2,835 | 1 | 2,835 | 0 | yes |
| 2017-06 | 3,096 | 3,091 | 5 | 3,091 | 5 | 3,091 | 0 | yes |
| 2017-07 | 3,462 | 3,457 | 5 | 3,457 | 5 | 3,457 | 0 | yes |
| 2017-08 | 2,646 | 2,643 | 3 | 2,643 | 3 | 2,643 | 0 | yes |
| 2017-09 | 2,819 | 2,815 | 4 | 2,815 | 4 | 2,815 | 0 | yes |
| 2017-10 | 3,117 | 3,117 | 0 | 3,117 | 0 | 3,117 | 0 | yes |
| 2017-11 | 2,800 | 2,798 | 2 | 2,798 | 2 | 2,798 | 0 | yes |
| 2017-12 | 2,882 | 2,882 | 0 | 2,882 | 0 | 2,882 | 0 | yes |
| 2018-01 | 2,697 | 2,673 | 24 | 2,673 | 24 | 2,673 | 0 | yes |
| 2018-02 | 2,825 | 2,821 | 4 | 2,821 | 4 | 2,821 | 0 | yes |
| 2018-03 | 3,170 | 3,165 | 5 | 3,165 | 5 | 3,165 | 0 | yes |
| 2018-04 | 3,003 | 2,999 | 4 | 2,999 | 4 | 2,999 | 0 | yes |
| 2018-05 | 3,264 | 3,262 | 2 | 3,262 | 2 | 3,262 | 0 | yes |
| 2018-06 | 3,637 | 3,636 | 1 | 3,636 | 1 | 3,636 | 0 | yes |
| 2018-07 | 3,947 | 3,944 | 3 | 3,944 | 3 | 3,944 | 0 | yes |
| 2018-08 | 3,078 | 3,076 | 2 | 3,076 | 2 | 3,076 | 0 | yes |
| 2018-09 | 3,217 | 3,215 | 2 | 3,215 | 2 | 3,215 | 0 | yes |
| 2018-10 | 3,556 | 3,556 | 0 | 3,556 | 0 | 3,556 | 0 | yes |
| 2018-11 | 3,421 | 3,421 | 0 | 3,421 | 0 | 3,421 | 0 | yes |
<!-- END GENERATED: batches -->

## Idempotency at every layer

The evidence build runs the full pipeline a second time on the same work directory and
records what the rerun changed.

<!-- BEGIN GENERATED: idempotency -->
| Layer | First run | Rerun | Evidence |
|---|---|---|---|
| Landing | 37 batches landed | already landed: 37; 106 files byte-identical: yes; ledger unchanged: yes | batch_id = month + source SHA-256; existing batches verified, not rewritten |
| Bronze | 68 landing files ingested (policy-period, quarantine, sample) | files processed: 0; Delta versions unchanged: yes | availableNow stream checkpoint + per-file checkpoint state + Delta txnAppId |
| Silver | 37 batches merged | batches processed: 0; rows inserted/updated/deleted: 0 | batch_log + hash-guarded CDC MERGE; Delta history operation metrics |
| Gold | 14 tables built | rows inserted/updated/deleted: 0 across 14 tables | hash-guarded MERGE; Delta history operation metrics |
<!-- END GENERATED: idempotency -->

How each layer achieves it:

| Layer | Mechanism |
|---|---|
| Landing | `batch_id` = renewal month + source SHA-256. An existing batch is verified by checksum and never rewritten |
| Bronze | `availableNow` file stream with a checkpoint, a per-file checkpoint state, and Delta `txnAppId`/`txnVersion` idempotent appends |
| Silver | `batch_log` of merged batches; CDC `MERGE` that updates only when `row_hash` changes |
| Gold | Full recompute from Silver written with hash-guarded `MERGE` (update only on hash change, delete rows that disappeared) |

## SCD2, leakage and privacy controls

<!-- BEGIN GENERATED: controls -->
| Control | Result |
|---|---|
| SCD2 versions / contracts / current versions | 102,439 / 53,450 / 53,450 |
| Overlapping version pairs | 0 |
| Contracts without exactly one current version | 0 |
| Empty or inverted effective ranges | 0 |
| Fact rows checked / without exactly one version / with the wrong version | 105,457 / 0 / 0 |
| Leakage: rows whose `prior_*` features differ from an independent recompute over strictly earlier periods | 0 of 105,457 |
| Leakage: first periods with non-zero prior features | 0 |
| Leakage: feature allow-list overlaps targets / excluded columns | 0 / 0 |
| Leakage: Bronze-only snapshot columns in Silver | 0 |
| Privacy: exact dates in `silver.policy_period` / in Gold tables | 0 / 0 |
| Privacy: restricted date rows = Silver contracts | 53,450 = 53,450 |
| Suppression: cells / below 10 / complementary | 223 / 3 / 3 |
| Suppression: smallest published cell (contracts) | 18 |
| Suppression audit: recoverable cells / small unions | 0 / 0 |
<!-- END GENERATED: controls -->

**What is executed, and what is only documented**

| Control | Status |
|---|---|
| SCD2 overlap / current-version / one-version-per-fact-row checks | Executed: `sql/reconcile/90_e2e_checks.sql`, every build |
| Leakage: `prior_*` features recomputed with a self-join over strictly earlier periods | Executed every build. Also a property test in `tests/test_silver_spark.py` |
| Leakage: feature allow-list excludes targets, outcomes and end-of-data snapshots | Executed (code check). No model is trained yet (ML is a later, separately approved step) |
| Privacy: exact birth and licence dates only in `restricted.policyholder_dates`; no dates or whole-year ages in Gold | Executed: Delta table schemas |
| Small-group suppression with complementary suppression and recoverability audit | Executed: `gold/disclosure.py` runs before any mart is written |
| Access control on the restricted schema and the internal row-level Gold tables | **NOT IMPLEMENTED**: needs Unity Catalog grants, masks and row filters in a Databricks workspace |

## Reproduce

Requirements: Windows PowerShell or any shell, Git, Docker Desktop, Python 3.11+ (for
the download script and lint). `make` is not needed. The source data is downloaded from
Mendeley Data (CC BY 4.0) and verified against pinned SHA-256 checksums. It stays
gitignored.

```powershell
git clone https://github.com/HarikaKoduri27/insurance-claims-lakehouse.git
cd insurance-claims-lakehouse
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

Download and verify the data (writes `data/raw/` and `data/manifest.json`):

```powershell
python scripts/download_data.py
```

Build the pinned runtime (Python 3.12, Java 17, PySpark 4.3.0, delta-spark 4.5.0):

```powershell
docker build -t claims-lakehouse .
```

Synthetic test suite (what CI runs; real-data tests skip):

```powershell
docker run --rm claims-lakehouse pytest -q -rs
```

Full suite including the real-data tests (data mounted read-write for the evidence folder,
results written as junit XML):

```powershell
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs --junitxml=data/evidence/pytest-docker.xml
```

Lint:

```powershell
ruff check .
ruff format --check .
sqlfluff lint sql/
```

Regenerate the evidence and this report from the real data (repo mounted, about 15
minutes). It runs the pipeline twice in an empty temporary directory:

```powershell
docker run --rm -v "${PWD}:/app" claims-lakehouse python -m claims_lakehouse.reconcile build
```

Add the lint and test-run gates (the `--ci-run` id is optional and read with `gh`), then
check that the evidence is aggregate-only and that this report matches it:

```powershell
python -m claims_lakehouse.reconcile attest --junit "Docker full suite incl. real data=data/evidence/pytest-docker.xml" --ci-run <run-id>
python -m claims_lakehouse.reconcile check
```

Verify what is committed:

```powershell
git status --short
git log --oneline -10
git ls-files docs/evidence data
```

`git ls-files data` must list only `data/README.md`. `docs/evidence/` must hold only
the aggregate summary.

## Data safety of the evidence file

The committed evidence holds counts, euro totals, exposure totals, statuses and check
results. `assert_aggregate_only` (`reconcile/evidence.py`) runs on every write and in CI,
and rejects:
- unknown top-level sections;
- keys that name identifiers or personal dates (`contract_id`, `id`, `birth`, `licence_date`,
  `period_start_date`, `effective_from`, `raw_line`…);
- any exact date in a value (only the pipeline parameter `data_cutoff` is allowed);
- lists longer than 64 items;
- nesting deeper than 6 levels;
- strings longer than 400 characters.

Per-batch rows are keyed by renewal month (`YYYY-MM`) and hold row counts only. Suppressed
population values are never written: the population cross-foot is checked from the
internal totals and only its pass/fail result is stored. Record-level run outputs
(`lakehouse/_control/`, `data/evidence/`) stay gitignored.
