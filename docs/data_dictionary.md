# Data dictionary

Source: `Motor vehicle insurance data.csv` (DOI 10.17632/5cxyb5fp4f.2). Grain: one row
per contract (`ID`) per annual period. "Source meaning" quotes or paraphrases the
publisher's variables file; anything beyond it is labelled *observed* (from
[`data_profile.md`](data_profile.md)).

**Terminology: `annual_premium`.** Silver renames the source `Premium` to `annual_premium`
(earlier drafts used `net_premium`). It is the premium for the annual policy period after
taxes, including internal and external expenses. It is **not earned premium**: no
exposure-based earning is applied. The source's word "net" is not used because it
would suggest a net-of-expenses figure.

All amounts are in **euros** (Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0)).

**Layers.** L = raw landing (byte-identical source lines), B = Bronze (source columns
as delivered, as strings, plus audit columns), S = Silver (typed, renamed), G = Gold.
In the Gold column, "band" means only a banded version reaches Gold, the API view and
dashboards.

**ML.** ✅ feature · 🎯 target · ⛔ excluded, with the reason in the notes.

## Policy-period source columns

| Source column | Silver name | Silver type | Source meaning | G | ML | Notes / flags |
|---|---|---|---|---|---|---|
| `ID` | `contract_id` | bigint | Internal number for each annual contract; one policyholder can have several rows | ✅ | ⛔ id | *Observed:* identifies one policyholder + vehicle contract; 53,502 distinct |
| `Date_start_contract` | `contract_start_date` | date | Start of the policyholder's contract (DD/MM/YYYY) | ✅ | (via tenure) | DQ: 68 rows after `Date_last_renewal` → quarantined `START_AFTER_RENEWAL` |
| `Date_last_renewal` | `period_start_date` | date | Date of last renewal | ✅ | ⛔ date | Partition key: `renewal_year`, `renewal_month` |
| `Date_next_renewal` | `period_end_date` | date | Date of next renewal | ✅ | ⛔ date | Always 365/366 days after start. Drives `is_mature` |
| `Date_birth` | `birth_date` | date | Insured's date of birth | band | ✅ as `age_at_period_start` | **Personal data.** Exact value only in Bronze and `restricted.policyholder_dates` (Unity Catalog column mask on the restricted table, step 12; Bronze not masked). Silver `policy_period` has the age only; Gold gets `age_band` |
| `Date_driving_licence` | `licence_date` | date | Date the driving licence was issued | band | ✅ as `driving_experience_years` | **Personal data.** As above (Silver: experience years only). DQ: 31 rows after `Date_last_renewal` → quarantined `LICENCE_AFTER_RENEWAL` |
| `Distribution_channel` | `distribution_channel` | string (`agent`/`broker`) | 0 agent, 1 insurance broker | ✅ | ✅ | |
| `Seniority` | *(Bronze only)* | — | Total years with the insurer | ⛔ | ⛔ **snapshot** | *Observed:* constant across a contract's periods → potential end-of-data snapshot, look-ahead risk. Bronze only (DD-008, approved) |
| `Policies_in_force` | `policies_in_force` | int | Policies held during the reference period | ✅ | ✅ lagged only | Varies by period. Only the previous period's value is used (`prior_policies_in_force`) |
| `Max_policies` | *(Bronze only)* | — | Maximum policies ever held | ⛔ | ⛔ **snapshot** | Constant per contract; "ever" includes the future. Bronze only (DD-008) |
| `Max_products` | *(Bronze only)* | — | Maximum products held at the same time | ⛔ | ⛔ **snapshot** | Constant per contract. Bronze only (DD-008) |
| `Lapse` | `lapse_count` | int | Policies cancelled in the current year of maturity | ✅ | ⛔ concurrent | Describes the outcome period. Lagged use only after review |
| `Date_lapse` | `contract_lapse_date` | date | Contract termination date | ✅ | ⛔ outcome | *Observed:* one date per contract, repeated on every row. Drives `lapsed_at_renewal` and exposure |
| `Payment` | *(Bronze only)* | — | Last payment method: 1 half-yearly, 0 annual | ⛔ | ⛔ **snapshot** | "Last" method, constant per contract → look-ahead risk. Bronze only (DD-008) |
| `Premium` | `annual_premium` | decimal(12,2) | Variables file: "Net premium amount associated with the policy during the current year". Per the EAJ paper: premium **after taxes, including internal and external expenses**; **not earned premium** | ✅ | candidate | Euros. Feature only via ablation (it encodes the insurer's own pricing) |
| `Cost_claims_year` | `claims_cost` | decimal(14,2) | Total cost of claims during the current year. Per the EAJ paper: **payments plus reserves**, i.e. an incurred-like cost, not paid claims | ✅ | 🎯 cost | Euros. Recent periods still have claims run-off (DD-009) |
| `N_claims_year` | `claims_count` | int | Number of claims during the current year | ✅ | 🎯 frequency | |
| `N_claims_history` | *(Bronze only)* | — | Claims over the whole life of the policy | ⛔ | ⛔ **leakage** | End-of-data snapshot that includes current and future periods (DD-007). Bronze only |
| `R_Claims_history` | *(Bronze only)* | — | Claims ÷ whole years in force | ⛔ | ⛔ **leakage** | As above. The paper's definition does not change this: it is built from the same history count (DD-007). Bronze only |
| `Type_risk` | `risk_type` | string | 1 motorbike, 2 van, 3 passenger car, 4 agricultural | ✅ | ✅ | Line-of-business dimension |
| `Area` | `area` | string (`rural`/`urban`) | 0 rural, 1 urban (>30,000 inhabitants) | ✅ | ✅ | |
| `Second_driver` | `has_second_driver` | boolean | 1 if several regular drivers declared | ✅ | ✅ | Constant per contract; treated as a declaration made at contract start |
| `Year_matriculation` | `registration_year` | int | Year the vehicle was registered | band | ✅ as `vehicle_age_years` | Quasi-identifier with other vehicle fields |
| `Power` | `power_hp` | int | Horsepower | band | ✅ | **Structural gap:** 0 on 1,764 motorbike/agricultural rows (not quarantined) → null + `power_missing` flag in Silver |
| `Cylinder_capacity` | `cylinder_cc` | int | Cylinder capacity | band | ✅ | |
| `Value_vehicle` | `vehicle_value_2019` | decimal(12,2) | Market value **on 31/12/2019** | band | ⛔ **look-ahead** | Euros. Measured after the data period. Banded for display; excluded from ML unless a documented justification is approved |
| `N_doors` | `doors` | int | Number of doors | ✅ | ✅ | 0 for motorbikes (structural) |
| `Type_fuel` | `fuel_type` | string (`petrol`/`diesel`/null) | P petrol, D diesel | ✅ | ✅ | Missing on the same 1,764 structural rows |
| `Length` | `length_m` | decimal(5,3) | Length in metres | band | ✅ | Missing 9.79%, mostly motorbikes (structural) |
| `Weight` | `weight_kg` | int | Weight in kilograms | band | ✅ | |

## Derived columns (Silver)

| Column | Definition |
|---|---|
| `renewal_year`, `renewal_month` | From `period_start_date`. Partition keys from landing onward |
| `is_mature` | `period_end_date <= 2018-12-31` (DD-009) |
| `lapsed_at_renewal` | `contract_lapse_date = period_start_date` (DD-010) |
| `lapse_in_period` | `period_start_date < contract_lapse_date < period_end_date` |
| `lapse_before_period` | `contract_lapse_date < period_start_date`: the contract lapsed before the period began. Retained flag; 404 real rows; exposure 0, premium and claim cost kept (DD-022) |
| `observed_end_date` | `least(period_end_date, contract_lapse_date if lapse_in_period, 2018-12-31)`; equals `period_start_date` when `lapsed_at_renewal` or `lapse_before_period` (exposure 0) |
| `exposure_years` | `datediff(observed_end_date, period_start_date) / 365.25`, floored at 0 |
| `period_seq` | 1, 2, 3… order of the period within its contract |
| `is_new_business` | `contract_start_date = period_start_date` |
| `age_at_period_start` | Whole years from `birth_date` to `period_start_date` |
| `driving_experience_years` | Whole years from `licence_date` to `period_start_date` |
| `vehicle_age_years` | `renewal_year − registration_year` |
| `prior_claims_count`, `prior_claims_cost`, `prior_periods_observed`, `prior_policies_in_force` | Sums or values over **earlier periods of the same contract only** (window ending one row before). 0 or null for the first observed period (see [`ml_plan.md`](ml_plan.md)) |
| `power_missing` | `power_hp` source value was 0 with missing fuel type (structural) |
| `gap_days_from_prior` | Days between the previous period's end and this period's start (0 = contiguous; null for the first period) |
| `parse_error_columns` | Columns whose present value could not be parsed (value set to null, row kept). Empty array on clean rows |
| `row_hash`, `silver_updated_at` | SHA-256 of the row's values (CDC change detection); time of the last real change |

Silver typing rules (NA/empty → null, strict date and number formats, code maps) and
the SCD2 dimension columns are in [silver.md](silver.md).

## Bands (Gold, API view, dashboards)

| Band | Cut points |
|---|---|
| `age_band` | under_18 (none in the data), 18–24, 25–34, 35–44, 45–54, 55–64, 65–74, 75+ |
| `experience_band` | 0–2, 3–5, 6–10, 11–20, 21–30, 31+ years |
| `vehicle_age_band` | 0–2, 3–5, 6–10, 11–15, 16+ years |
| `power_band` | missing, <75, 75–99, 100–129, 130–169, 170+ hp |
| `vehicle_value_band` | <5k, 5–10k, 10–20k, 20–30k, 30k+ euros (2019 value) |

## Audit and lineage columns (every table)

| Column | Meaning |
|---|---|
| `record_origin` | `source` for real records; `synthetic_fixture` only inside tests |
| `batch_id` | Landing batch, e.g. `pp-201601-00061a64e355` (period + first 12 characters of the source SHA-256) |
| `source_file` | Source file name as published |
| `source_sha256` | SHA-256 of the source file the row came from |
| `source_line_number` | Line number in the source file (header = 1) |
| `ingested_at` | UTC time the batch was first landed (unchanged on idempotent reruns) |

## Supplementary sample: `sample type claim.csv`

| Source column | Silver name | Meaning | Notes |
|---|---|---|---|
| `ID` | `contract_id` | Same contract id as the main file | No period column |
| `Cost_claims_year` | `claims_cost_year` | Annual claim cost of the matching period | Matches a main-file period for 5,255 keys; 3 ambiguous |
| `Cost_claims_by_type` | `claims_cost_by_type` | Cost of this claim type in that year | Sums exactly to `Cost_claims_year` per contract |
| `Claims_type` | `claim_type` | One of 9 types | Sample covering 33.5% of contracts with claims; 132 exact duplicate rows (removed in Silver, counted in reconciliation) |
| — | `source_row_count` | Silver: number of identical source rows this row stands for | `sum = ` Bronze sample rows |
| — | `is_sample` | Always true: the table is a sample, never joined to the policy-period fact | |
