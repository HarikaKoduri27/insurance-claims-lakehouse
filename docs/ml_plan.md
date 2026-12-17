# ML plan: claim frequency and annual claim cost

Status: **superseded by [`ml.md`](ml.md)** (step 9, implemented). This is the plan as
written before step 9 was specified; differences are listed in
[ml.md](ml.md#deviations-from-the-earlier-plan). DRIFT-001 below refers to the first
version of that entry, since rewritten as a composition effect.

These are **pricing-style risk models**, not fraud models: the source has no fraud
labels, and none are invented.

## Targets

| Model | Target | Distribution | Exposure handling |
|---|---|---|---|
| Frequency | `claims_count` per period | Poisson | Rate target `claims_count / exposure_years` with `sample_weight = exposure_years`. For Poisson this is the same as a log(exposure) offset. |
| Cost (pure premium) | `claims_cost` per period | Tweedie (power to tune, ~1.5) | Rate target `claims_cost / exposure_years`, weight `exposure_years` |
| Cost, alternative | severity = `claims_cost / claims_count` on periods with claims | Gamma | weight `claims_count`; combined as frequency × severity |

## Population and time split

Model population = mature periods (`period_end_date <= 2018-12-31`) that are **not**
lapsed at renewal, did **not** lapse before the period began (DD-022), have exposure > 0,
and were not quarantined (see
[`metric_definitions.md`](metric_definitions.md)).

| Split | Renewal dates (`period_start_date`) | Why |
|---|---|---|
| Train | 2015-11-01 → 2017-06-30 | Earlier periods only |
| Test | 2017-07-01 → 2017-12-31 | Later, fully observed periods (they end Jul–Dec 2018) |
| Excluded from evaluation | 2018 renewals (`is_mature = false`) | Claims incomplete (DD-009). Scored for monitoring only; never used to judge accuracy. |

There is no random split: a contract's later period must never train a model that is
then judged on its earlier period. Row counts and **exposure totals** per split are
logged with every run and copied into the results.

**Known shift.** The training window spans the November 2016 frequency step (DRIFT-001),
and the test window lies after it. Test results are reported as they come out, with a
model that includes `renewal_year` compared against one that does not.

## Features

**Used** (all known at the start of the period):

| Group | Features |
|---|---|
| Risk and contract | `risk_type`, `area`, `distribution_channel`, `has_second_driver`, `is_new_business`, contract tenure in years at period start (from `contract_start_date`) |
| Driver (derived, banded in Gold) | `age_at_period_start`, `driving_experience_years` |
| Vehicle | `vehicle_age_years`, `power_hp` + `power_missing`, `cylinder_cc`, `weight_kg`, `length_m` (missing allowed), `doors`, `fuel_type` |
| Strictly lagged history | `prior_claims_count`, `prior_claims_cost`, `prior_periods_observed`, `prior_policies_in_force`. Built from earlier periods of the same contract only; 0/null on the contract's first observed period, flagged by `prior_periods_observed = 0` |
| Candidate, tested | `renewal_year` (DRIFT-001); `annual_premium` (premium after taxes incl. expenses, **not earned premium**; ablation only, because it encodes the insurer's own pricing) |

**Excluded:**

| Column | Reason |
|---|---|
| `N_claims_history`, `R_Claims_history` | End-of-data snapshots that include future periods (DD-007). Never leave Bronze. |
| `Seniority`, `Max_policies`, `Max_products`, `Payment` | Constant per contract → potential end-of-data snapshots, look-ahead risk (DD-008, approved). Bronze only, never features. |
| `Lapse`, `Date_lapse`, `lapsed_at_renewal`, `lapse_in_period`, `lapse_before_period` | Describe what happened during or after the period |
| `Value_vehicle` | Market value on 31/12/2019, after the period. Excluded unless a documented justification is approved. |
| `claims_count`, `claims_cost` of the same period | Targets |
| `contract_id`, raw dates | Identifiers |

## Leakage checks (automated, results logged with each run)

1. **Lag test (unit test).** Change a contract's later period (claims, cost, policies)
   and assert that every earlier period's `prior_*` features are unchanged.
2. **Feature allow-list.** Training fails if any excluded column, or any column whose
   name contains `history`, `lapse`, `seniority`, `max_`, `payment` or `2019`, reaches
   the feature matrix.
3. **Split check.** Every training period starts before every test period. 2018
   renewals are absent from both.
4. **Single-feature check.** Fit each feature on its own. Any feature that alone gives
   a near-perfect fit (normalized Gini > 0.9) stops the run for review.

## Models

| Role | Frequency | Cost |
|---|---|---|
| Baseline | Intercept-only rate (portfolio mean frequency) | Intercept-only pure premium |
| Interpretable | Poisson GLM (scikit-learn `PoissonRegressor`) with one-hot categories and banded numerics | Tweedie GLM (`TweedieRegressor`) |
| Main | `HistGradientBoostingRegressor(loss="poisson")` | Gamma GBM for severity × frequency GBM, compared with the Tweedie GLM |

## Evaluation (test split only)

- Mean Poisson deviance (frequency) and mean Tweedie deviance (cost), exposure-weighted,
  compared with the baseline.
- Normalized Gini from the exposure-weighted Lorenz curve (risk ranking).
- AvE by predicted decile, and by risk type / area / channel.
- Permutation importance on the test split, plus GLM coefficients, to explain the models.
- **Drift:** PSI per feature between train and test, and train vs. immature 2018
  (monitoring only).

## MLflow

- One experiment per target.
- Params: feature list, split boundaries, exposure totals, row counts.
- Metrics: the evaluation list above.
- Artifacts: Lorenz and AvE plots, permutation importance, leakage-check report.
- The best model per target is registered (Unity Catalog registry on Databricks, local
  MLflow registry in Docker).
- Batch scoring writes `predicted_frequency`, `predicted_claims_cost`, `ave_ratio` and
  `model_version` into Gold for every period, the immature ones included, flagged.
