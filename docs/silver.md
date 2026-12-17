# Silver layer (step 6)

Silver turns the Bronze strings into typed, documented policy periods, keeps their
history, and derives the exposure, maturity and lagged attributes that Gold and the
models will use. Every transformation is a `.sql` file in [`sql/silver/`](../sql/silver)
(clean under SQLFluff, dialect `databricks`). Python only orders the files, substitutes
table names and writes the reconciliation report
([`silver/run.py`](../src/claims_lakehouse/silver/run.py)).

Status: **implemented and tested locally** (Delta Lake OSS, synthetic fixtures in CI,
real data in Docker). Not deployed to Databricks. Unity Catalog masks and grants for
the restricted table are **not configured**. On Databricks the same SQL runs against
Unity Catalog names, but that has not been run or tested.

## Architecture

```mermaid
flowchart LR
    B1[bronze.policy_period_raw] -->|new batch_ids| ST[01 stage: NA/empty→null,<br/>strict parse, codes]
    ST -->|bad key| PE[silver.policy_period_parse_errors]
    ST --> RD[02 MERGE<br/>restricted.policyholder_dates]
    ST --> CB[03 combine with existing<br/>periods of affected contracts]
    RD -. ages only .-> DV
    CB --> DV[04 derive: exposure, maturity,<br/>bands, prior_* lags]
    DV -->|05 MERGE on contract_id + period_start_date| PP[silver.policy_period]
    PP -->|06 rebuild affected contracts| D2[silver.dim_contract_scd2]
    B2[bronze.claim_type_sample_raw] -->|07 dedup| CT[silver.claim_type_sample]
    BQ[bronze.policy_period_quarantine] -. counted, not read .-> RC[90/91 reconciliation]
    PP --> RC
    PE --> RC
```

A run reads only Bronze batches that are not yet in `silver.batch_log`. Contracts
touched by those batches are "affected". Their periods are re-derived **together with the
periods already in Silver**, so a late batch with an earlier period updates the lags of
the later ones, and the SCD2 history is rebuilt for those contracts only.

## SQL order

| File | What it does |
|---|---|
| `00_create_tables.sql` | `CREATE TABLE IF NOT EXISTS` for the six Silver/restricted tables |
| `01_stage_policy_period.sql` | Views: `stg_pp_raw` (new batches; `NA` and `''` → null), `stg_pp_typed` (strict parsing + `parse_error_columns`), `stg_pp_rejects` (key not usable), `stg_pp` (one version per key: latest `landed_at`, `batch_id`, line) |
| `02_merge_policyholder_dates.sql` | MERGE exact birth/licence dates into `restricted.policyholder_dates` (newer versions only) |
| `03_combine_policy_period.sql` | `silver_affected_contracts`; `pp_combined` = existing Silver periods of those contracts ∪ staged versions; the newest landed version of each key wins |
| `04_derive_policy_period.sql` | `pp_derived`: lapse flags, observed end, exposure, maturity, ages and bands, `prior_*` lags, `row_hash` |
| `05_merge_policy_period.sql` | MERGE into `silver.policy_period` (update only if `row_hash` differs); MERGE rejects into the parse-error table (insert only) |
| `06_dim_contract_scd2.sql` | Rebuild SCD2 versions for affected contracts; MERGE: insert new, update changed, delete obsolete |
| `07_claim_type_sample.sql` | Deduplicate the claim-type sample; MERGE (full refresh semantics, `WHEN NOT MATCHED BY SOURCE THEN DELETE`) |
| `08_log_batches.sql` | Record the processed batch_ids (written last, so a failed run is simply repeated) |
| `90_reconciliation.sql`, `91_reconciliation_by_batch.sql` | Scalar and per-batch reconciliation against Bronze |

Placeholders like `${t_policy_period}` become ``delta.`<path>` `` locally and
`claims.silver.policy_period` on Databricks (`Target.sql_ref`). A bare `$` such as a
regex anchor is left alone.

## Tables

| Table | Key | Contents |
|---|---|---|
| `silver.policy_period` | `contract_id, period_start_date` | Typed source columns (Bronze-only columns removed), derived attributes, `parse_error_columns`, lineage (`batch_id`, `landing_file`, `landing_line_number`, `source_sha256`, `landed_at`), `record_origin`, `row_hash`, `silver_updated_at`. Not partitioned (105k rows); `renewal_year` and `renewal_month` are kept as columns |
| `restricted.policyholder_dates` | `contract_id` | Exact `birth_date`, `licence_date` (constant per contract in the data). Only place outside Bronze where they exist |
| `silver.policy_period_parse_errors` | `batch_id, landing_file, landing_line_number` | Rows whose key could not be parsed, with the raw values and `error_reason` |
| `silver.dim_contract_scd2` | `contract_version_key` | SCD Type 2 contract history (below) |
| `silver.claim_type_sample` | the four source values | Deduplicated sample, `source_row_count`, `is_sample = true` |
| `silver.batch_log` | `batch_id` | Bronze batches already merged, with their row counts |

Column-level definitions: [data dictionary](data_dictionary.md).

## Parsing rules

- `NA` and the empty string become null **explicitly**: `nullif(nullif(x, 'NA'), '')`.
  Nothing else is treated as missing.
- Dates must match `^[0-9]{2}/[0-9]{2}/[0-9]{4}$` and parse with `dd/MM/yyyy`
  (`try_to_timestamp`, so a bad value gives null, never an error).
- Amounts: digits with at most 2 decimals, `DECIMAL(12,2)` / `DECIMAL(14,2)`, in euros.
  `Length` allows 3 decimals (`DECIMAL(5,3)`). Integers must be digits only.
- Codes are mapped to labels (`0/1` channel → `agent`/`broker`, `Type_risk` 1–4 →
  `motorbike`/`van`/`passenger_car`/`agricultural`, `Area` → `rural`/`urban`, `P/D` →
  `petrol`/`diesel`). An unknown code is a parse failure, not a guess.
- `Premium` → `annual_premium`: euros, annual premium after taxes including internal
  and external expenses. **Not earned premium.**
- `Power = 0` with `Type_fuel = NA` is the structural motorbike/agricultural gap seen in
  profiling: `power_hp` null, `power_missing = true`. It is not a parse failure.
- A value that is present but cannot be parsed becomes null and its column is listed
  in `parse_error_columns`. The row is **kept** (retained flag).
- If the contract ID or period start cannot be parsed, or the line was rescued as
  malformed, the row has no key: it goes to `silver.policy_period_parse_errors` with
  `UNPARSEABLE_ID`, `UNPARSEABLE_PERIOD_START` or `RESCUED_LINE`.

Landing already quarantines rows with impossible dates (DD-016), so the 98 quarantined
rows never reach Silver. They are counted in the reconciliation, not re-processed.

## CDC MERGE

The source never re-delivers a record. The CDC logic is still built and tested,
because replays, corrected files and late months are normal in production.

- **Key:** `contract_id, period_start_date`.
- **Version order:** `landed_at`, then `batch_id`, then line number. The newest
  version wins, both within a run (`stg_pp`) and against what Silver already holds
  (`pp_combined`). An older version replayed later never overwrites a newer one.
- **Idempotence:** each row carries `row_hash` (SHA-256 of all output values except
  the timestamp). `WHEN MATCHED AND s.row_hash <> t.row_hash THEN UPDATE`: an
  identical rerun updates nothing, so `silver_updated_at` stays the same.
- **Progress:** `silver.batch_log` is written last. If it is lost or a run fails
  half-way, all batches are offered again and the MERGEs turn them into no-ops (tested).
- **Late and out-of-order batches:** because the affected contracts are re-derived as a
  whole, an earlier period arriving after a later one fixes `period_seq` and every
  `prior_*` of the later periods (tested).
- **Deletes:** the source has no delete signal. Deletes are not implemented.

## SCD Type 2 contract dimension

`silver.dim_contract_scd2`, one row per contract version.

- **Tracked attributes** (change detection): `annual_premium`, `policies_in_force`,
  `lapse_count`, compared with `attr_hash = sha2(to_json(struct(...)))`. They are the
  only attributes that change between renewals in the data. The static attributes
  (channel, risk type, area, second driver, contract start) are carried for context.
- **New version when:** first period (`first_period`), the tracked attributes change
  (`attribute_change`), or there is a gap or overlap before the period
  (`continuity_gap`).
- **Columns:** `contract_version_key = xxhash64(contract_id, effective_from)`
  (deterministic surrogate key, so reruns produce the same key), `version_number`,
  `effective_from` (first period start), `effective_to` (last period end, or
  `9999-12-31` for the current version), `is_current`, `change_reason`,
  `periods_in_version`, `last_period_end_date`, `gap_days_before`.
- **Gaps are reported, not filled.** A version ends at its last period's end date. If
  the next period starts later, the dimension has a hole of exactly `gap_days_before`
  days and the next version has `change_reason = 'continuity_gap'`.
- **Maintenance:** affected contracts are rebuilt from `silver.policy_period`. A MERGE
  inserts new versions, updates changed ones and deletes versions the rebuild no longer
  produces (a late earlier period can split or merge versions).
- `silver.contract_current` from the original table design is **not built**: the
  current state is `WHERE is_current` on this dimension.

## Exposure and maturity

Cut-off: `DATA_CUTOFF = 2018-12-31` (end of the observed renewals).

| Flag | Rule |
|---|---|
| `lapsed_at_renewal` | `contract_lapse_date = period_start_date`: the period was never in force. Exposure 0 |
| `lapse_in_period` | `period_start_date < contract_lapse_date < period_end_date` |
| `lapse_before_period` | `contract_lapse_date < period_start_date` (see finding below) |
| `observed_end_date` | start if `lapsed_at_renewal`, else the earliest of `period_end_date`, the lapse date (if inside the period) and the cut-off |
| `exposure_years` | `greatest(datediff(observed_end_date, period_start_date), 0) / 365.25`, 6 decimals |
| `is_mature` | `period_end_date <= 2018-12-31`. Every 2018 period ends in 2019, so all 2018 periods are immature, as required |

A lapse on or after the period end does not shorten the period (the policy ran the full
year).

**Finding: lapse date before the period start (404 real rows).** In 404 rows (404
contracts) the contract's lapse date is earlier than the period start, by 1–336 days. All
are the contract's last period, and none has claims. The approved exposure rule
does not cover this case. Silver applies the rule as approved (the lapse is not inside
the period, so full exposure) and flags the rows with `lapse_before_period = true`. The
alternative (treat as not in force, exposure 0) is an open decision for review and has
**not** been applied.

## Derived attributes

| Attribute | Rule | Use |
|---|---|---|
| `age_at_period_start` | whole years from `birth_date` to period start | ML feature; Gold gets `age_band` only |
| `driving_experience_years` | whole years from `licence_date` to period start | ML feature; Gold gets `experience_band` only |
| `vehicle_age_years` | `renewal_year - registration_year` | ML feature |
| `age_band` | `under_18`, `18-24`, `25-34`, …, `65-74`, `75+` | Gold |
| `experience_band` | `0-2`, `3-5`, `6-10`, `11-20`, `21-30`, `31+` | Gold |
| `vehicle_age_band` | `0-2`, `3-5`, `6-10`, `11-15`, `16+` | Gold |
| `power_band` | `missing`, `<75`, `75-99`, `100-129`, `130-169`, `170+` hp | Gold |
| `vehicle_value_band` | `<5k`, `5-10k`, `10-20k`, `20-30k`, `30k+` euros (2019 valuation) | Gold display only, **not** an ML feature |
| `period_seq` | position of the period in the contract (1 = first observed) | ML feature |
| `is_new_business` | `contract_start_date = period_start_date` | ML feature |
| `prior_periods_observed` | periods before this one | ML feature |
| `prior_claims_count`, `prior_claims_cost` | sums over **earlier** periods only | ML feature |
| `prior_policies_in_force` | previous period's value | ML feature |
| `gap_days_from_prior` | days between the previous period's end and this start | continuity check |

Bands use the derived values, so no exact date reaches them. Suppression of groups with
fewer than 10 contracts is a **Gold** requirement and is not done in Silver.

## Privacy and leakage

- `silver.policy_period` has no `birth_date` or `licence_date`. They exist only in
  `restricted.policyholder_dates` and are read once, inside the derive view, to compute
  ages (test: schema checks plus a check of the DDL).
- `N_claims_history`, `R_Claims_history`, `Seniority`, `Max_policies`, `Max_products`
  and `Payment` stay in Bronze. No Silver SQL statement reads them (tested with comments
  stripped).
- The ML feature contract is code: [`silver/features.py`](../src/claims_lakehouse/silver/features.py)
  lists the allowed features, targets, offset and every excluded column with its reason.
  `vehicle_value_2019` and its band are excluded (look-ahead: valued 31/12/2019).
  Outcome columns (lapse, observed end, concurrent policies in force) are excluded.
- **Lag windows end one row before the current period**
  (`ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING`, and `lag`). The strongest test runs
  the production `04_derive_policy_period.sql` on 40 random contracts, then changes the
  claims, cost and policies of every "future" period and adds a new future period. No
  `prior_*` value of any earlier period may change. It checks 80+ periods with a fixed seed.

## Claim-type sample

The sample is deduplicated on all four source values. `source_row_count` records how
many source rows each output row stands for, so `sum(source_row_count) = Bronze rows`.
The table is never joined to `silver.policy_period` (DD-013), and its columns never
appear there (tested).

## Reconciliation

Each run writes `lakehouse/_control/silver_reconciliation.json` and
`silver_reconciliation_by_batch.csv`. The core equation is:

```
Bronze rows processed = Silver rows + superseded versions + parse-error rows
```

A superseded version is an older Bronze version of a key that a newer one replaced. The
run also reports NA/empty → null counts per column, retained parse failures, lapse
flags, mature/immature, exposure totals, continuity gaps and overlaps, SCD2 counts, the
sample's input/output/duplicates, and the Bronze quarantine count (kept apart, not
read by Silver).

## Tests

| File | Where | What |
|---|---|---|
| `tests/test_silver_sql.py` | everywhere (no Spark) | splitter, placeholder rendering, every placeholder supplied, file order, lag window frames, Bronze-only columns not read, restricted dates only in the restricted table, feature allow-list |
| `tests/test_silver_spark.py` | CI + Docker (`spark`) | schema, typing, NA → null, retained parse errors, key rejects, exposure, cut-off, maturity, `lapse_before_period`, bands, lags, **future-invariance property test**, reconciliation, SCD2 (versions, one current, no overlap, gap reported), sample dedup, rerun and lost batch log, CDC update and stale version, late and out-of-order batches |
| `tests/test_silver_realdata.py` | Docker with `data/` (`realdata`) | real counts below, rerun no-op |

Fixture: [`tests/fixtures/synthetic/policy_periods_silver_synthetic.csv`](../tests/fixtures/synthetic/policy_periods_silver_synthetic.csv)
(13 hand-written rows, IDs 9301+).

## Real-data results (Docker)

Run on 2026-12-16 in the `claims-lakehouse` image (PySpark 4.3.0, delta-spark 4.5.0) with
the git-ignored `data/` folder mounted: land → Bronze → Silver → Silver again. **5/5
Silver real-data tests passed**, and the whole suite passed in the same run (**120 passed**,
including 12 real-data tests, 19 min 36 s). The evidence file
`data/evidence/silver_reconciliation_realdata.json` stays git-ignored.

**Bronze → Silver**

| Measure | Rows |
|---|---|
| Bronze rows processed (37 batches) | 105,457 |
| Silver `policy_period` rows | 105,457 |
| Superseded versions | 0 (no key is delivered twice) |
| Parse-error rows (unusable key) | 0 |
| Rows kept with a retained parse failure | 0 |
| **Balanced:** 105,457 = 105,457 + 0 + 0 | yes |
| Bronze quarantine (from landing, not read by Silver) | 98 |
| Source total: 105,457 + 98 | 105,555 |

**Null conversions (exactly as many nulls as `NA`/empty strings in Bronze)**

| Column | Bronze `NA` / `''` | Silver null |
|---|---|---|
| `Type_fuel` → `fuel_type` | 1,761 `NA` | 1,761 |
| `Length` → `length_m` | 10,309 `NA` | 10,309 |
| `Date_lapse` → `contract_lapse_date` | 70,332 `''` | 70,332 |
| `Power = 0` → `power_hp` null, `power_missing` | — | 1,761 |

**Exposure and maturity**

| Measure | Value |
|---|---|
| Mature periods (end ≤ 2018-12-31) | 69,689 |
| Immature periods | 35,768 (all start in 2018; immature outside 2018: 0) |
| `lapsed_at_renewal` (exposure 0) | 14,431 |
| `lapse_in_period` (exposure cut at the lapse) | 3,518 |
| `lapse_before_period` (flagged, full exposure, open: DD-022) | 404 (332.24 exposure years) |
| Zero-exposure rows | 14,431 |
| Total exposure | 74,277.22 years (mature periods: 57,786.16) |
| Continuity gaps / overlaps between consecutive periods | 0 / 0 |

**SCD2 and restricted dates**

| Measure | Value |
|---|---|
| Contracts in Silver | 53,450 |
| Dimension versions | 102,439 = 53,450 first + 48,989 attribute changes + 0 gaps |
| Current versions | 53,450 (one per contract) |
| `restricted.policyholder_dates` rows | 53,450 (one per contract) |

**Claim-type sample**

| Measure | Rows |
|---|---|
| Bronze sample rows | 7,366 |
| Exact duplicates removed | 132 |
| Silver sample rows | 7,234 |
| Source rows represented (`sum(source_row_count)`) | 7,366 |
| Parse failures | 0 |

**Rerun.** The second Silver run found no new batches and produced an identical
reconciliation.
