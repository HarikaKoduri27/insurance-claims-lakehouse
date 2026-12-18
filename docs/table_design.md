# Table design: landing → Bronze → Silver → Gold

Status per layer: **Landing: implemented (step 4). Bronze: implemented locally on Delta
OSS, tested in CI and validated on the real data in Docker (step 5). The Databricks Auto Loader path ran on Databricks Free Edition
on 2026-12-18.** Silver and Gold are designed here and not yet implemented.

Unity Catalog names are `${catalog}.<schema>.<table>`, with schemas `landing` (a volume),
`bronze`, `silver`, `gold` and `restricted`. Every table carries the audit columns from
the [data dictionary](data_dictionary.md#audit-and-lineage-columns-every-table).

```mermaid
flowchart LR
    SRC[Source CSV<br/>verified SHA-256] -->|replay by renewal month| L[landing/policy_period<br/>renewal_year=/renewal_month=]
    SRC -->|single batch| LS[landing/claim_type_sample]
    SRC -->|rule failures| Q[landing/quarantine<br/>reason codes]
    SRC -->|unreadable rows| R[landing/rejected]
    L -->|Auto Loader / availableNow| B1[bronze.policy_period_raw]
    Q --> BQ[bronze.policy_period_quarantine]
    LS --> B2[bronze.claim_type_sample_raw]
    B1 --> S1[silver.policy_period]
    S1 --> S3[silver.dim_contract_scd2]
    S1 --> SR[restricted.policyholder_dates<br/>masked]
    B2 --> S4[silver.claim_type_sample]
    S1 & S3 --> G[gold star schema + marts]
    S4 --> G2[gold.mart_claim_type_sample]
```

## Raw landing (step 4, implemented)

Root: `LANDING_DIR` (default `data/landing`, git-ignored). It becomes a Unity Catalog
volume on Databricks and an S3 prefix on AWS later.

```
landing/
├── policy_period/
│   └── renewal_year=2016/renewal_month=01/
│       ├── part-201601.csv          # header + source lines, byte-identical
│       └── _batch.json              # batch metadata (separate from the data)
├── quarantine/policy_period/
│   └── renewal_year=2016/renewal_month=01/
│       └── quarantine-201601.csv    # source columns unchanged + dq_reason_codes + source_line_number
├── rejected/policy_period/
│   └── rejected-<sha12>.csv         # unreadable lines + reason (none in the real data)
├── claim_type_sample/source_version=2/
│   ├── part-0000.csv
│   └── _batch.json
└── _control/
    ├── batch_ledger.json            # one entry per batch_id (idempotency record)
    └── reconciliation.csv           # per batch: source/landed/quarantined/rejected/duplicates
```

- **Batch** = all source rows whose `Date_last_renewal` falls in one calendar month.
  `batch_id = pp-YYYYMM-<first 12 characters of the source SHA-256>`, so the same source
  file and month always produce the same id.
- **Idempotency.** A batch whose partition already holds the same `batch_id` and an
  intact checksum is skipped (`already_landed`). If the partition holds a different
  `batch_id` (the source changed), the run stops unless `--replace` is given. Files are
  written to a temporary name and renamed into place only when complete.
- **Ordering.** Batches land in chronological order. Landing an earlier month after a
  later one is allowed but recorded as `out_of_order: true` in the ledger.

## Bronze (step 5, implemented)

Full description: [bronze.md](bronze.md).

| Table | Grain | Contents |
|---|---|---|
| `bronze.policy_period_raw` | landed source line | All 30 source columns **as exact strings** (`NA` kept as `"NA"`, empty kept as `""`), including the Bronze-only `N_claims_history`, `R_Claims_history`, `Seniority`, `Max_policies`, `Max_products`, `Payment`; audit columns `ingested_at`, `source_file`, `batch_id`, `record_origin`; lineage `landing_file`, `landing_line_number`, `source_sha256`, `landed_at`, `renewal_year`, `renewal_month`, `_rescued_data` |
| `bronze.policy_period_quarantine` | quarantined source line | Same, plus `dq_reason_codes` and `source_line_number` from landing |
| `bronze.claim_type_sample_raw` | source line | 4 source columns as strings + audit and lineage columns (duplicates still present) |

Access: data engineers only. Bronze holds exact personal dates.

## Silver (step 6, implemented)

Details, rules and results: [silver.md](silver.md).

| Table | Grain / key | Logic |
|---|---|---|
| `silver.policy_period` | `contract_id, period_start_date` | Typed and renamed per the dictionary. Bronze-only columns (DD-007, DD-008) dropped. Derived: lapse flags, `observed_end_date`, `exposure_years`, `is_mature`, `period_seq`, `is_new_business`, ages and bands, `vehicle_age_years`, `power_missing`, lagged `prior_*` features, `parse_error_columns`. Incremental CDC `MERGE` on the key (DD-019). Exact `birth_date`/`licence_date` are **not** stored here. |
| `restricted.policyholder_dates` | `contract_id` | Exact `birth_date`, `licence_date`. Unity Catalog column mask `governance.mask_exact_date` on both (step 12; reader group `admins` on Free Edition, see [governance](governance.md)). |
| `silver.policy_period_parse_errors` | `batch_id, landing_file, landing_line_number` | Rows whose key cannot be parsed, with raw values and reason |
| `silver.dim_contract_scd2` | `contract_version_key` (`contract_id, effective_from`) | SCD Type 2 on `annual_premium` (after taxes incl. expenses; **not earned premium**), `policies_in_force`, `lapse_count`. `effective_from`, `effective_to`, `is_current`, `change_reason`, `gap_days_before` (DD-020). The current state of a contract is `WHERE is_current`; the separate `contract_current` table from the first design was not built. |
| `silver.claim_type_sample` | the four source values | Exact duplicates removed (132 on the real data), `source_row_count`, `is_sample = true`. **Never joined to the policy-period fact.** |
| `silver.batch_log` | `batch_id` | Bronze batches already merged |

## Gold (step 7, implemented)

Details, ERD, API contract and results: [gold.md](gold.md).

| Table | Type | Contents |
|---|---|---|
| `gold.fact_policy_period` | fact, one row per period | Keys to the dimensions; `annual_premium`, `claims_cost` (euros), `claims_count`, `exposure_years`, `maturity`, `lapse_outcome`, `exposure_group`, `in_headline`. Row-level, internal |
| `gold.dim_contract` | dimension (SCD2) | Contract versions from Silver; the fact joins on `[effective_from, effective_to)` |
| `gold.dim_renewal_month` | dimension | Calendar month, quarter, maturity |
| `gold.dim_vehicle_band` | dimension | Vehicle age, power, fuel and 2019 value bands |
| `gold.dim_driver_band` | dimension | Age band × experience band (no dates, no whole-year ages) |
| `gold.dim_area`, `gold.dim_channel`, `gold.dim_risk_type` | dimension | Source codes with labels; `-1` = unknown |
| `gold.mart_portfolio_monthly` | aggregate, suppressed | Headline / zero-exposure / all-period metrics by renewal month |
| `gold.mart_segment` | aggregate, suppressed | Same metrics by risk type, area, channel and age band, per maturity |
| `gold.mart_lapse_retention` | aggregate, suppressed | Retention and in-period lapse by renewal month |
| `gold.mart_sensitivity` | aggregate, suppressed | The six approved populations, all and mature periods |
| `gold.mart_claim_type_sample` | aggregate, suppressed | Claim-type mix from the sample only, labelled `SAMPLE ONLY` |
| `gold.api_segment_metrics` | API-ready view contract | Union of the monthly and segment marts; no API server |

Built in step 9, outside the Gold rebuild (so the Step 8 reconciliation is unchanged):
`gold.ml_policy_score` (one row per eligible period: cohort, immature flag, predicted
frequency and severity, expected annual cost, decile, model versions),
`gold.ml_review_queue` (top expected-cost decile per cohort) and
`gold.ml_review_queue_summary` (by segment, suppressed). See [`ml.md`](ml.md). Not built:
model outputs on the fact itself, and an API view of the queue. Reconciliation is written to `_control/gold_reconciliation.json` rather
than to a table.
