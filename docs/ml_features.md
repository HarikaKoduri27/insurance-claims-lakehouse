# ML feature dictionary (step 9)

The allow-list lives in code: [`src/claims_lakehouse/ml/features.py`](../src/claims_lakehouse/ml/features.py)
(`FEATURE_FAMILIES`, `FEATURES`). The model frame
[`sql/ml/01_model_frame.sql`](../sql/ml/01_model_frame.sql) selects only these columns
plus keys, flags, the exposure offset and the two targets. Every matrix given to a model
passes `assert_feature_columns`, which fails on any extra or missing column and on any
name containing a forbidden fragment.

**Prediction point.** A period is scored at its renewal date (`period_start_date`). A
feature is allowed only if it is known at that date.

## Features used

| Feature | Family (approved) | Definition | Known at the renewal date because |
|---|---|---|---|
| `prior_claims_count` | lagged prior claims | Sum of `claims_count` over the contract's **earlier** periods (Silver window ending `1 PRECEDING`); 0 on the first observed period | Built only from periods that started earlier. See *timing caveat* below |
| `prior_claims_cost` | lagged prior claims | Sum of `claims_cost` (euros, payments + reserves) over earlier periods | Same window as above |
| `prior_periods_observed` | lagged prior claims | Number of earlier periods of the contract in the data; 0 = first observed period (prior values are 0, not "no claims history") | Counting earlier rows only |
| `age_band` | driver age bands | Policyholder age at the period start, banded in Silver: under_18, 18-24, 25-34, 35-44, 45-54, 55-64, 65-74, 75+ | Birth date is fixed; only the band leaves Silver |
| `experience_band` | driving-experience bands | Years since the licence date at the period start, banded: 0-2, 3-5, 6-10, 11-20, 21-30, 31+ | Licence date is fixed; only the band is used |
| `risk_type` | risk type | Source codes 1 motorbike, 2 van, 3 passenger car, 4 agricultural ([data dictionary](data_dictionary.md)) | Contract attribute at renewal |
| `area` | area | 0 rural, 1 urban (> 30,000 inhabitants) | Contract attribute at renewal |
| `distribution_channel` | channel | 0 agent, 1 insurance broker | Contract attribute at renewal |
| `vehicle_age_band` | vehicle bands | Years since registration at the period start, banded: 0-2, 3-5, 6-10, 11-15, 16+ | Registration year is fixed |
| `power_band` | vehicle bands | Engine power (hp), banded: <75, 75-99, 100-129, 130-169, 170+, missing | Vehicle attribute |
| `fuel_type` | vehicle bands | Petrol / diesel (missing = `unknown`) | Vehicle attribute |
| `prior_policies_in_force` | policies in force (timing-valid form) | `Policies_in_force` of the contract's **previous** period; 0 on the first observed period | The previous period's value is recorded before this renewal |

Missing categorical values become the level `unknown`. Numeric features are used as they
are by the gradient-boosting models; for the GLMs they are capped (counts at 5, periods at
3) and the euro amount is log-transformed, then standardized.

## Excluded

| Column(s) | Why |
|---|---|
| `N_claims_history`, `R_Claims_history` | Whole-life snapshot taken at extraction (2019), so it includes future periods. Never leaves Bronze (DD-007). |
| `Seniority`, `Max_policies`, `Max_products`, `Payment` | Constant per contract: end-of-data snapshots, look-ahead risk (DD-008). Bronze only. |
| `Value_vehicle` → `vehicle_value_2019`, `vehicle_value_band` | Market value on 31/12/2019, after every period. |
| `Date_birth`, `Date_driving_licence` | Exact personal dates. Held only in `restricted.policyholder_dates`. |
| `age_at_period_start`, `driving_experience_years`, `vehicle_age_years` | Whole-year values. Step 9 uses bands only. |
| `policies_in_force` (same period) | Can change during the outcome period; the previous period's value is used instead. |
| `lapsed_at_renewal`, `lapse_in_period`, `lapse_before_period`, `contract_lapse_date` | Outcomes of the period. |
| `exposure_years` | Realized exposure depends on a lapse during the period. Used only as the offset / weight and to turn a rate into an expected count. |
| `claims_count`, `claims_cost` | Targets. |
| `annual_premium` | Not in an approved feature family (it encodes the insurer's own pricing). |
| `has_second_driver`, `is_new_business`, `period_seq`, `renewal_year`, `cylinder_cc`, `doors`, `length_m`, `weight_kg` | Known at renewal, but not in an approved feature family for step 9. `renewal_year` (a candidate in the earlier ML plan) is therefore not tested; see [ml.md](ml.md#deviations-from-the-earlier-plan). |
| `contract_id`, dates | Keys, used only to split and to join scores back. |

## Leakage safeguards

1. **Allow-list in code** checked on every fit and prediction (`LeakageError`).
2. **SQL projection**: the model frame never selects a snapshot, look-ahead, lapse-outcome
   or exact-date column; a test reads the SQL and fails if one appears.
3. **Strict lags**: Silver `prior_*` windows end at `1 PRECEDING` (property-tested since
   step 6).
4. **End-to-end test** ([`tests/test_ml_spark.py`](../tests/test_ml_spark.py)): two
   synthetic sources differ only in (a) the outcomes and policies in force of every
   period starting on or after 2017-07-01 and (b) the snapshot columns on every row. Both
   go through landing → Bronze → Silver → model frame → training. Every feature and
   target of the earlier periods, every test-window feature, the training populations,
   the model selection and every model's predictions on the earlier periods must be
   identical.
5. **Chronological split** checked at run time (`SplitError`): every training period
   starts before every test period; no 2018 period is trained on or evaluated.
6. **Ranking alarm** (real-data test): any model with a normalized Gini of 0.9 or more on
   the test set fails the run for review.

## Timing caveat (not fixable with this source)

`prior_claims_count` and `prior_claims_cost` use earlier periods' values **as extracted in
2019**. At the actual renewal date some of those claims might not yet have been reported,
and reserves would have been at an earlier stage of development. The source has no
as-of history, so the as-at-renewal values cannot be reconstructed. The lag rule (earlier
periods only) holds; the development stage of those values does not match a live
system exactly.
