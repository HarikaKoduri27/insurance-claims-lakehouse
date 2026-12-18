# Gold layer (step 7)

Gold turns Silver into a star schema and a small set of **suppressed** marts, plus an
API-ready view contract. Every transformation is a `.sql` file in
[`sql/gold/`](../sql/gold), clean under SQLFluff. Python orders the files, runs a
disclosure audit before any mart is written, and writes the reconciliation
([`gold/run.py`](../src/claims_lakehouse/gold/run.py),
[`gold/disclosure.py`](../src/claims_lakehouse/gold/disclosure.py)).

Status: **implemented and tested locally** (Delta Lake OSS; synthetic fixtures in CI, real
data in Docker). **Not built:** dashboards, an API server, ML outputs. **Not done:**
Databricks deployment, Unity Catalog grants, masks or row filters.

## ERD

```mermaid
erDiagram
    dim_renewal_month ||--o{ fact_policy_period : "renewal_month_key"
    dim_contract ||--o{ fact_policy_period : "contract_version_key (SCD2)"
    dim_vehicle_band ||--o{ fact_policy_period : "vehicle_band_key"
    dim_driver_band ||--o{ fact_policy_period : "driver_band_key"
    dim_area ||--o{ fact_policy_period : "area_key"
    dim_channel ||--o{ fact_policy_period : "channel_key"
    dim_risk_type ||--o{ fact_policy_period : "risk_type_key"
    fact_policy_period ||--o{ mart_portfolio_monthly : "aggregated, suppressed"
    fact_policy_period ||--o{ mart_segment : "aggregated, suppressed"
    fact_policy_period ||--o{ mart_lapse_retention : "aggregated, suppressed"
    fact_policy_period ||--o{ mart_sensitivity : "aggregated, suppressed"
    mart_portfolio_monthly ||--o{ api_segment_metrics : "union, no new numbers"
    mart_segment ||--o{ api_segment_metrics : "union, no new numbers"

    fact_policy_period {
        bigint contract_id PK
        date period_start_date PK
        int renewal_month_key FK
        bigint contract_version_key FK
        bigint vehicle_band_key FK
        bigint driver_band_key FK
        int area_key FK
        int channel_key FK
        int risk_type_key FK
        decimal annual_premium "euros, not earned premium"
        decimal claims_cost "euros, payments + reserves"
        int claims_count
        double exposure_years
        string maturity "mature | immature"
        string lapse_outcome
        boolean in_headline
    }
    dim_contract {
        bigint contract_version_key PK
        bigint contract_id
        date effective_from
        date effective_to
        boolean is_current
        string change_reason
    }
    dim_renewal_month {
        int renewal_month_key PK
        int renewal_year
        int renewal_month
        string maturity
    }
    dim_vehicle_band {
        bigint vehicle_band_key PK
        string vehicle_age_band
        string power_band
        string fuel_type
        string vehicle_value_band "display only"
    }
    dim_driver_band {
        bigint driver_band_key PK
        string age_band
        string experience_band
    }
    dim_area {
        int area_key PK
        string area_name
    }
    dim_channel {
        int channel_key PK
        string channel_name
    }
    dim_risk_type {
        int risk_type_key PK
        string risk_type_name
    }
```

`mart_claim_type_sample` is built from `silver.claim_type_sample` alone and has **no
relationship** with the fact (DD-013).

## SQL order

| File | What it does |
|---|---|
| `00_create_tables.sql` | `CREATE TABLE IF NOT EXISTS` for the 14 Gold tables |
| `01_dimensions.sql` | Code lists (`VALUES`), renewal months (one per calendar month in range), vehicle and driver bands, contract versions from Silver SCD2; hash-guarded MERGE each |
| `02_fact_policy_period.sql` | Fact source view and a grain guard that the runner checks before writing |
| `03_merge_fact.sql` | MERGE the fact on `contract_id, period_start_date` |
| `04_cells.sql` | Expand fact rows into published cells, aggregate, decide suppression (primary + complementary) |
| *(audit)* | `gold/disclosure.py`: no mart is written if a suppressed group is recoverable |
| `05_marts.sql` | Portfolio by month, segments, lapse/retention, sensitivity, claim-type sample |
| `06_api_segment_metrics.sql` | API-ready view contract |
| `90_reconciliation.sql`, `91_crossfoot.sql` | Fact vs Silver, joins, treatments, mart cross-foot |

Gold is recomputed from Silver on every run (105k rows). Every write is a MERGE that
updates a row only when its hash changes and deletes rows that no longer exist, so a
rerun writes nothing and keeps `gold_updated_at`.

## Star schema

| Table | Grain / key | Notes |
|---|---|---|
| `fact_policy_period` | `contract_id, period_start_date` | Same grain as `silver.policy_period`. Measures: `annual_premium`, `claims_cost`, `claims_count`, `exposure_years`. Flags: `maturity`, `lapse_outcome` (`in_force_full_period`, `lapsed_in_period`, `lapsed_at_renewal`, `lapse_before_period`), `exposure_group` (`at_risk`, `zero_exposure`), `in_headline`. Row-level and **internal**: not a published surface |
| `dim_contract` | `contract_version_key` | SCD Type 2 versions from Silver. The fact picks the version whose `[effective_from, effective_to)` contains the period start; versions never overlap, so exactly one matches (checked before every write) |
| `dim_renewal_month` | `renewal_month_key` (`yyyymm`) | Calendar month, quarter, `maturity` (all periods starting in a month share it) |
| `dim_vehicle_band` | `vehicle_band_key` | Vehicle age band, power band, fuel type, 2019 value band (display only, never a model feature) |
| `dim_driver_band` | `driver_band_key` | Age band × driving-experience band |
| `dim_area`, `dim_channel`, `dim_risk_type` | small integer key | Source codes with labels; key `-1` = `unknown` (code not parseable), so no row is dropped |

**Privacy.** No Gold table has a birth date, licence date or whole-year age
(`age_at_period_start`, `driving_experience_years` and `vehicle_age_years` stay in Silver).
Driver and vehicle attributes reach Gold as bands only (tested on every table's columns).

## Metrics and populations

Definitions: [metric_definitions.md](metric_definitions.md). All money in euros;
`annual_premium` is the premium after taxes incl. internal and external expenses,
**not earned premium**.

| Metric | Formula |
|---|---|
| `claims_ratio` | `claims_cost / annual_premium` |
| `claim_frequency` | `claims_count / exposure_years` (claims per exposure-year) |
| `claim_severity` | `claims_cost / claims_count` |
| `pure_premium` | `claims_cost / exposure_years` |
| `retention_rate` | periods in force / periods offered at renewal |
| `in_period_lapse_rate` | periods lapsed during the period / periods in force |

| Column group | Population |
|---|---|
| `headline_*` | Headline: excludes `lapsed_at_renewal` and `lapse_before_period` (both zero exposure) |
| `zero_exposure_*` | The two excluded groups together. Premium and claim cost stay visible, nothing is deleted |
| `all_*` | Headline + zero exposure (NULL if either part is suppressed) |

Mature and immature are never mixed: the monthly mart carries `maturity` per month, and
the segment mart has one row per segment **and** maturity. The sensitivity mart reports
the six approved populations for `all` and `mature` periods.

## Marts

| Table | Grain | Contents |
|---|---|---|
| `mart_portfolio_monthly` | renewal month | Headline, zero-exposure and all-period premium, cost, claims, exposure, claims ratio, frequency, severity, pure premium |
| `mart_segment` | `segment_type` × `segment_value` × `maturity` | The four segment marts in one table: `risk_type`, `area`, `channel`, `age_band`. Same columns as the monthly mart |
| `mart_lapse_retention` | renewal month | Periods offered, not in force (lapsed at or before the period start), in force, lapsed during the period, in force for the full period; retention and in-period lapse rates |
| `mart_sensitivity` | `period_scope` × `population` | `headline_excl_both`, `excl_lapsed_at_renewal`, `excl_lapse_before_period`, `all_periods`, `only_lapsed_at_renewal`, `only_lapse_before_period` |
| `mart_claim_type_sample` | claim type | **SAMPLE ONLY** (`is_sample`, `sample_label`): deduplicated sample rows, contracts, cost by type. Not portfolio totals; never joined to the fact |

## Suppression

Every group published with fewer than **10 distinct contracts** is suppressed (value
NULL, `*_suppressed = true`, reason `below_min_contracts`). That alone is not enough,
because a hidden value can often be recomputed by subtraction (total minus the
published cells). Three layers stop that:

1. **One cell model for all marts** (`04_cells.sql`). Each published number is an
   aggregate over one cell, and each cell belongs to a *partition* whose total can be
   known elsewhere (for example, all risk types for mature headline periods add up to
   the mature headline total). If a partition has a suppressed cell, the smallest
   further cells are hidden too (`complementary`) until at least two cells are hidden
   and they hold at least 10 contracts together.
2. **Design that avoids new margins.** Marts publish disjoint groups (headline vs zero
   exposure; lapsed during the period vs in force) rather than overlapping
   populations. The sensitivity mart builds each population from three disjoint
   components and publishes it only if every component it contains is published, so
   no difference of two published rows can reveal a hidden group. The lapse-before-period
   and lapsed-at-renewal groups are split only in the sensitivity mart (portfolio level),
   never by month or segment, where they would be small.
3. **Disclosure audit before writing** (`gold/disclosure.py`). Every cell is a 0/1 vector
   over *atoms* (renewal month × risk type × area × channel × age band × lapse outcome;
   claim type for the sample). A hidden cell is exactly recoverable from published numbers
   if and only if its vector lies in the span of the published vectors plus the totals
   assumed public (whole portfolio, its mature part, whole sample). The audit checks every
   suppressed cell, and the union of each partition's hidden cells if that union is under
   10 contracts. If anything is recoverable, the run stops and **no mart is written**.

The API-ready view is a union of mart rows and adds no number, so it cannot undo
suppression (tested). The fact and `dim_contract` are row-level internal tables with the
same access as Silver.

**Limits.** The audit covers exact recovery by addition and subtraction. It does not
model interval bounds that non-negativity allows (a hidden cell is known to lie between
0 and the hidden total). The threshold applies to published Gold surfaces. In Unity
Catalog the six published tables are tagged `published` and the fact and dimensions
`internal`; the grant template exposes only the published ones, but no grant is applied
(no analytics principal exists in Free Edition; see [governance](governance.md)).

## API-ready view

`gold.api_segment_metrics`: a view contract for a future read-only API. **No API server is
built or deployed.** Locally the view is materialized as a Delta table by
`06_api_segment_metrics.sql`; on Databricks the same `SELECT` would be the body of a view.

**Grain:** one row per `dimension_type` × `dimension_value` × `maturity`.
**Key:** (`dimension_type`, `dimension_value`, `maturity`).
**Refresh:** rebuilt from the marts at the end of every Gold run (after Silver). A rerun
with unchanged input rewrites no row (`gold_updated_at` unchanged). Data window: renewals
Nov 2015 – Nov 2018; nothing newer will arrive (the source is a 2019 extract).

| Field | Type | Meaning |
|---|---|---|
| `dimension_type` | string | `renewal_month`, `risk_type`, `area`, `channel`, `age_band` |
| `dimension_value` | string | `YYYY-MM` for months; the band or code label otherwise (`unknown` = not parseable) |
| `maturity` | string | `mature` (period ended by 2018-12-31) or `immature` (2018 renewals; claims still developing) |
| `currency` | string | Always `EUR` |
| `premium_basis` | string | Annual premium after taxes incl. internal and external expenses; not earned premium |
| `headline_population` | string | Population rule of the `headline_*` fields |
| `suppressed` | boolean | True if any part of the row is suppressed |
| `headline_suppressed` | boolean | Headline group has fewer than 10 contracts, or is hidden as a complement |
| `headline_contracts` | bigint | Distinct contracts (NULL if suppressed) |
| `headline_periods` | bigint | Policy periods |
| `headline_annual_premium` | decimal(18,2) | Sum of annual premium, euros |
| `headline_claims_cost` | decimal(18,2) | Sum of claim cost (payments + reserves), euros |
| `headline_claims_count` | bigint | Sum of claims |
| `headline_exposure_years` | double | Sum of exposure, years (2 dp) |
| `headline_claims_ratio` | double | `claims_cost / annual_premium` |
| `headline_claim_frequency` | double | `claims_count / exposure_years` |
| `headline_claim_severity` | double | `claims_cost / claims_count` |
| `zero_exposure_suppressed` | boolean | Zero-exposure group suppressed |
| `zero_exposure_periods` | bigint | Periods lapsed at renewal or before the period began |
| `zero_exposure_annual_premium` | decimal(18,2) | Their premium, euros (kept, never deleted) |
| `zero_exposure_claims_cost` | decimal(18,2) | Their claim cost, euros |
| `all_claims_ratio` | double | Claims ratio over all periods (NULL if either part is suppressed) |
| `row_hash` | string | Change detection |
| `gold_updated_at` | timestamp | Last time the row's values changed |

**Suppression behaviour for consumers.** A suppressed field is NULL, never 0. Do not
treat NULL as zero, and do not try to recompute it. Consumers must not combine this view
with row-level tables.

## Reconciliation

Each run writes `lakehouse/_control/gold_reconciliation.json` and `gold_crossfoot.csv`.

| Check | Rule |
|---|---|
| Fact vs Silver | Same rows and keys; premium, claim cost, claims and exposure equal |
| SCD2 join | Every fact row has exactly one contract version; no orphan keys in any dimension |
| Sensitivity | Gold population totals (premium, cost, exposure, periods) equal `sql/silver/92_metric_sensitivity.sql` for every population and scope; published mart rows equal them |
| Cross-foot | For every mart and population: published + suppressed raw values = fact (or sample) population |
| Treatments | Zero-exposure rows have exposure 0; no immature period before 2018; no month with mixed maturity; flags equal Silver |
| Idempotency | Rows inserted, updated and deleted by each run's Delta commits (rerun: all 0) |

## Tests

| File | Where | What |
|---|---|---|
| `tests/test_gold_sql.py` | everywhere (no Spark) | placeholders, DDL for every table, no dates or ages in any Gold table, sample never in the fact, suppression flags on every published mart, API reads only marts, populations |
| `tests/test_gold_disclosure.py` | everywhere (no Spark) | audit: single hidden cell recoverable from a total; complementary suppression protects it; small hidden union flagged; recovery through another mart detected |
| `tests/test_gold_spark.py` | CI + Docker | fact vs Silver, SCD2 join, dimensions, privacy on every table, **suppression of a 9-contract group, complementary suppression of an 11-contract group, publication of an exactly-10-contract group**, differencing attack, sensitivity masking, API adds nothing, sample mart, the disclosure gate, zero exposure, lapse/retention, sensitivity vs Silver, cross-foot, rerun writes nothing |
| `tests/test_gold_realdata.py` | Docker with `data/` | real counts and totals below |

Fixtures: [`policy_periods_gold_synthetic.csv`](../tests/fixtures/synthetic/policy_periods_gold_synthetic.csv)
(80 periods, IDs 9401–9480) and
[`claim_type_sample_gold_synthetic.csv`](../tests/fixtures/synthetic/claim_type_sample_gold_synthetic.csv).

## Real-data results (Docker)

Full suite in the pinned Docker image with `data/` mounted (2026-12-16):
**167 passed, 0 failed, 0 skipped** (38 min). `tests/test_gold_realdata.py` lands the raw
file, ingests Bronze, builds Silver, builds Gold, then runs Gold again.
The evidence JSON is written under `data/evidence/` and is git-ignored.

**Star schema.** Fact = Silver: 105,457 rows, 105,457 distinct keys, 0 rows without a
contract version, 0 orphan keys, 0 unknown codes.

| Table | Rows |
|---|---|
| `fact_policy_period` | 105,457 |
| `dim_contract` | 102,439 versions (= Silver SCD2), 53,450 current |
| `dim_renewal_month` | 37 (Nov 2015 – Nov 2018) |
| `dim_vehicle_band` | 238 |
| `dim_driver_band` | 36 |
| `dim_area` / `dim_channel` / `dim_risk_type` | 3 / 3 / 5 (incl. `unknown`) |
| `mart_portfolio_monthly` / `mart_lapse_retention` | 37 / 37 |
| `mart_segment` | 30 |
| `mart_sensitivity` | 12 |
| `mart_claim_type_sample` | 9 |
| `api_segment_metrics` | 67 |

**Fact vs Silver totals.** Premium €33,318,874.23, claim cost €16,186,963.79, 41,610
claims, exposure 73,944.99 years: equal in both. Zero-exposure rows: 14,835, none with
exposure. Flags equal Silver on every row. No month mixes maturity. No immature period
before 2018.

**Sensitivity (mart = Silver `92_metric_sensitivity.sql`, all 12 rows tie, none
suppressed).**

| Population | Periods | Premium € | Claim cost € | Claims ratio | Frequency |
|---|---:|---:|---:|---:|---:|
| Headline (all) | 90,622 | 28,315,897.24 | 16,166,282.56 | 0.5709 | 0.5617 |
| Headline (mature) | 58,940 | 18,554,239.43 | 13,871,078.37 | 0.7476 | 0.6337 |
| Excl. lapsed at renewal (all / mature) | 91,026 / 59,230 | | | 0.5683 / 0.7439 | |
| Excl. lapse before period (all / mature) | 105,053 / 69,399 | | | 0.4877 / 0.6286 | |
| All periods (all / mature) | 105,457 / 69,689 | 33,318,874.23 / 22,165,127.98 | | 0.4858 / 0.6260 | |
| Only lapse before period (all) | 404 | 130,032.57 | 0.00 | 0.0000 | n/a (no exposure) |
| Only lapsed at renewal (all) | 14,431 | 4,872,944.42 | 20,681.23 | 0.0042 | n/a (no exposure) |

Headline severity: €389.22 per claim (all), €380.73 (mature). Exposure is 73,944.99 years
(all) and 57,496.33 (mature) in every population, because the excluded groups carry none.

**Headline by renewal year** (sum of the published monthly rows; none suppressed): claims
ratio 0.998 (2015, mature), 0.927 (2016), 0.549 (2017), 0.235 (2018, immature, claims still
developing). Frequency 0.873, 0.809, 0.441, 0.310. The 2016→2017 change is
[DRIFT-001](drift_log.md), measured in step 9 as mostly a change in the mix of first- and
later-observed periods.

**Suppression.** 223 cells; 3 below 10 contracts and 3 complementary:
- 2 renewal months whose in-period lapse split had a group under 10. Both split cells are
  hidden (6,316 periods); offered, in-force and retention are still published.
- The claim types `fire` (below 10) and `other` (complementary): 38 sample rows,
  €78,720.03.

No monthly, segment or sensitivity row needed suppression on the real data. The audit
found **0 recoverable cells and 0 recoverable small unions**: 6,688 atoms, 220 published
vectors, rank 163.

**Cross-foot.** 15 checks, 15 tie: every mart's published + suppressed raw totals equal
its fact or sample population, and the API view equals the marts it reads.

**Idempotency.** The first run inserted every row: fact 105,457, `dim_contract` 102,439,
marts as above. The second run committed one MERGE per table with **0 inserted, 0
updated, 0 deleted** in all 14 tables (from `DESCRIBE HISTORY` operation metrics). Its
reconciliation is identical.
