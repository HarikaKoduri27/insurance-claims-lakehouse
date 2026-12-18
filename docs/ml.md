# ML: claim frequency, severity and expected cost (step 9)

> **Caveat first.** The prior-period claims pattern is an unexplained property of the
> source data. The features are timing-valid, but their predictive performance must not
> be presented as ordinary insurance pricing performance. The comparison that reflects
> ordinary rating factors is the **ablation** model below.

These are pricing-style risk models trained on one anonymized Spanish motor portfolio
(2015–2018). There are no fraud labels and none are invented. The review queue they
feed is a prioritization list for human review: **not** an automated claim decision, an
underwriting decision or a pricing recommendation. Nothing here is a production model.

| Document | Contents |
|---|---|
| [ml_features.md](ml_features.md) | Feature dictionary: definitions, timing, exclusions, leakage safeguards |
| [ml_evaluation.md](ml_evaluation.md) | Every metric, calibration and drift table, generated from the run |
| [model_cards/claims_frequency.md](model_cards/claims_frequency.md) | Model card: frequency |
| [model_cards/claims_severity.md](model_cards/claims_severity.md) | Model card: severity and the combined expected cost |
| [drift_log.md](drift_log.md) | DRIFT-001 rewritten as a measured composition effect |

Code: [`src/claims_lakehouse/ml/`](../src/claims_lakehouse/ml) and
[`sql/ml/01_model_frame.sql`](../sql/ml/01_model_frame.sql).

## Population and split

| Set | Renewal dates | Periods | Exposure-years | Claims | Claim cost (EUR) |
|---|---|---|---|---|---|
| Train | 2015-11-01 → 2017-06-30 | 43,623 | 42,526.17 | 30,247 | 11,394,952.71 |
| … selection fit | 2015-11 → 2016-12 | 30,207 | 29,441.53 | 24,059 | 8,929,772.67 |
| … selection validation | 2017-01 → 2017-06 | 13,416 | 13,084.64 | 6,188 | 2,465,180.04 |
| Test | 2017-07-01 → 2017-12-31 | 15,317 | 14,970.16 | 6,186 | 2,476,125.66 |
| … first-observed | | 5,240 | 5,094.47 | 3,571 | 1,478,904.34 |
| … later-observed | | 10,077 | 9,875.68 | 2,615 | 997,221.32 |
| Immature 2018 (scored, flagged, never trained or evaluated) | 2018 | 31,682 | 16,448.66 | 5,102 so far | 2,295,204.19 so far |

- **Eligible** = headline population (not lapsed at renewal, not lapsed before the period)
  with exposure > 0. The 14,835 zero-exposure periods are excluded. Train + test =
  58,940 periods and 57,496.33 exposure-years, exactly the mature headline population of
  the [Step 8 reconciliation](reconciliation.md); a real-data test pins this tie.
- **Chronological, no random split.** `SplitError` stops the run if any training period
  starts on or after a test period, if the windows overlap, or if a 2018 period reaches
  training or evaluation.
- **Selection inside the training window.** Each baseline and challenger is fitted on
  Nov 2015–Dec 2016 and compared on Jan–Jun 2017. The rule was fixed before any test
  result existed: the challenger is selected only if its validation deviance is lower.
  The selected models are then refitted on the whole training window and evaluated once
  on the test set. The test set is never used to choose.
- **Renewal period handled explicitly.** Each row is one policy period, keyed by its
  renewal date, and the split is by that date. A contract's earlier periods can be in
  training while its next period is in the test set; the test period's features use only
  earlier periods. Training periods that start in early 2017 run to early 2018, so their
  outcomes overlap the test periods in calendar time. This is a cohort-by-renewal-date
  evaluation, not a strict "as known on 1 July 2017" deployment simulation; the source has
  no claim dates with which to cut outcomes at a calendar date.

## The prior-period claims pattern

Measured on the raw source file (independently of this pipeline), a contract's claims in
one period depend almost deterministically on its previous period:

| Previous period's claims | Share of next periods with any claim |
|---|---|
| 0 | 1.5% |
| 1 | 0.6% |
| 2 | 33.5% |
| 3+ | 66.3% |

Among July–December 2017 renewals, a contract's first period in the data averages 0.68
claims, while a second period following a claim-free first period averages 0.01. Consecutive costs are not copies (of 3,865 consecutive
pairs that both have claims, 86 have identical cost). **The cause is unknown.** It may
reflect how the dataset was constructed or extracted, but nothing in the available
documentation says so, and no explanation is assumed.

Consequences:
1. The full-feature models are dominated by `prior_claims_count`, `prior_claims_cost`,
   `prior_periods_observed` and `prior_policies_in_force` (which is 0 exactly on
   first-observed periods: verified on all 105,457 periods).
2. `prior_periods_observed` is also a proxy for calendar time, because the data begins in
   November 2015.
3. Ranking and deviance figures of the full-feature models are therefore **not**
   ordinary pricing performance. They are reported, but not headlined.

## Models

| Role | Frequency (claims per exposure-year) | Severity (cost per claim) |
|---|---|---|
| Reference | Training-average rate | Training-average severity |
| Baseline | Poisson GLM (`PoissonRegressor`, log link) | Gamma GLM (`GammaRegressor`, log link) |
| Challenger | `HistGradientBoostingRegressor(loss="poisson")` | `HistGradientBoostingRegressor(loss="gamma")` |
| Alternative for cost | Tweedie GLM (power 1.5) on pure premium, compared with frequency × severity | |

- **Exposure offset.** Frequency models are fitted on `claims_count / exposure_years` with
  `sample_weight = exposure_years`. For the log-link Poisson loss this has the same
  minimiser as a count model with a `log(exposure)` offset; a unit test checks that with
  no usable features both models recover sum(claims) / sum(exposure), not the unweighted
  mean of rates.
- **Severity and zero claims.** Two-stage approach: severity is fitted only on periods
  with at least one claim, target `claims_cost / claims_count`, weight `claims_count`.
  Zero-claim periods carry no severity information; they enter through the frequency
  model. (A unit test checks that adding zero-claim rows does not change the severity
  fit.) Chosen over a single Tweedie model because it keeps "how often" and "how much"
  separately explainable; the Tweedie GLM is reported as an alternative.
- **Expected cost** = predicted frequency × predicted severity. For evaluation it is
  multiplied by the period's realized exposure; for scoring the annual figure is used,
  because realized exposure depends on a later lapse.
- Hyperparameters are fixed in code (no test-set tuning); seed `20170701`.

### Feature sets

| Set | Features | Role |
|---|---|---|
| **Full** (approved primary) | age band, experience band, risk type, area, channel, vehicle age band, power band, fuel type, `prior_claims_count`, `prior_claims_cost`, `prior_periods_observed`, `prior_policies_in_force` | Main models, registered, used for scoring |
| **Ablation** | the eight banded / categorical features only | First-class comparison with ordinary rating factors |

The ablation removes the whole prior-claims family and the prior-period count, as
specified, **and** `prior_policies_in_force`. That column is the previous period's count of
policies, so it is 0 exactly on first-observed periods; leaving it in would have put the
first-observed / later indicator back into the ablation. This is the only difference
from the literal instruction, made so that the ablation measures what it is meant to.

## Results (test set, July–December 2017)

Full tables, deciles and segments: [ml_evaluation.md](ml_evaluation.md).

**Selection (validation slice).**

| Feature set | Frequency: GLM vs GBM (Poisson deviance) | Selected | Severity: GLM vs GBM (Gamma deviance) | Selected |
|---|---|---|---|---|
| Full | 0.8988 vs 0.9427 | GLM | 2.2292 vs 2.3213 | GLM |
| Ablation | 1.7994 vs 1.7799 | GBM | 2.1953 vs 2.3399 | GLM |

**Frequency (test).** Mean Poisson deviance; D² against the training-average rate.

| Feature set | Training average | GLM | GBM | Selected | A/E of selected |
|---|---|---|---|---|---|
| Full | 1.6298 | 0.9142 (D² 0.44) | 0.8392 (D² 0.49) | GLM | 0.90 |
| Ablation | 1.6298 | 1.5659 (D² 0.04) | 1.5558 (D² 0.05) | GBM | 0.58 |

- With the full feature set, the **GBM challenger did better than the selected GLM on the
  test set** (also on expected cost: Tweedie deviance 43.82 vs 50.28). It lost on the
  validation slice, so under the pre-fixed rule the GLM stays selected. No switch is made
  on test results.
- The ablation improves on the training average by only about 4–5% of deviance. Its
  over-prediction (A/E 0.58) follows from the drift below: the training years contain a
  much larger share of high-frequency first-observed periods.

**Severity (test, 3,178 periods with claims).** Neither severity model meaningfully beats
the flat average: Gamma deviance 1.8832 for the training-average severity, 1.8680 for the
GLM (D² 0.008) and 1.8899 for the GBM (D² −0.004, worse than the average). Ablation GLM:
D² 0.0005. On first-observed periods both are worse than the average. **The severity
models have no demonstrated predictive value**; in practice the expected cost behaves like
frequency × a near-constant severity.

**Expected cost (test, EUR 2,476,125.66 actual).**

| Feature set | Model | Tweedie dev. (p=1.5) | MAE (EUR) | RMSE (EUR) | A/E |
|---|---|---|---|---|---|
| — | Training average | 69.45 | 344.52 | 928.92 | 0.62 |
| Full | Selected (GLM × GLM) | 50.28 | 234.67 | 908.66 | 0.93 |
| Full | GBM × GBM | 43.82 | 230.94 | 903.16 | 0.91 |
| Full | Tweedie GLM | 59.71 | 241.24 | 928.35 | 0.88 |
| Ablation | Selected (GBM × GLM) | 68.45 | 336.64 | 929.77 | 0.62 |
| Ablation | Tweedie GLM | 67.29 | 337.74 | 930.83 | 0.62 |

RMSE barely moves for any model: individual period costs are dominated by a few large
claims that no feature predicts.

**First-observed vs later-observed (test).**

| Stratum | Periods | Exposure | Claims | Frequency | Full GLM freq. D² | Ablation freq. D² | Full selected cost D² | Ablation selected cost D² |
|---|---|---|---|---|---|---|---|---|
| First-observed | 5,240 | 5,094.47 | 3,571 | 0.701 | 0.009 | 0.018 | −0.025 | −0.095 |
| Later-observed | 10,077 | 9,875.68 | 2,615 | 0.265 | 0.689 | 0.051 | 0.445 | 0.076 |

Within first-observed periods (where no prior history exists) every model is close to
the training average, and the full models are no better than the ablation. Almost all of
the full models' advantage sits in later-observed periods, i.e. in the prior-period
pattern. Within later-observed periods the full GLM's lowest deciles predict about 1 and 4
claims where 25 and 56 occurred (A/E 21 and 14): the near-zero predictions after a
claim-free period are too extreme. Normalized Gini is not headlined here; it is in
[ml_evaluation.md](ml_evaluation.md) with its definition and limits.

**Segments.** Segment A/E for risk type, area, channel and age band is in
[ml_evaluation.md](ml_evaluation.md). For the selected full models, frequency A/E ranges
from 0.80 (vans) to 1.33 (age 75+, 203 contracts), leaving aside agricultural vehicles
(120 contracts, no claims). Motorbike cost A/E is 2.21 on 1,206 contracts while their
frequency A/E is 1.09; the reason is not analysed.

## Drift

See [DRIFT-001](drift_log.md#drift-001--20162017-frequency-change-a-measured-composition-effect).
In short, about 83% of the fall in frequency between 2016 and 2017 renewals is a change
in the mix of first-, second- and third-observed periods. Feature PSI is small for every
banded feature (≤ 0.012 train → test) and large for `prior_periods_observed` (2.07) and
`prior_policies_in_force` (0.64): the same composition shift.

## MLflow (local only)

- Tracking and registry in a local SQLite store (`MLFLOW_DIR`, default `data/mlflow`,
  gitignored). No remote server, no production registry.
- One parent run per training job with tags (git commit, versions, seed), parameters
  (split ranges, feature list, populations, selections), and artifacts:
  `feature_config.json`, `evaluation/test_metrics.json`, `selection.json`,
  `calibration_deciles.json`, `segment_calibration.json`, `by_observation.json`,
  `ablation.json`, `drift.json`.
- Ten child runs (five models × two feature sets), each with its parameters, test
  metrics and the logged model.
- Registered models with alias `selected`: `claims_frequency`, `claims_severity` (full)
  and `claims_frequency_ablation`, `claims_severity_ablation`. Each version is tagged
  with its estimator, feature set and seed. Tests load each by alias and check that it
  reproduces the in-memory predictions.
- MLflow 3 stores scikit-learn models with skops, which refuses types it is not told to
  trust. The job lists the exact types it uses (its own GLM transform, the
  gradient-boosting tree predictor, three scikit-learn loss classes, scikit-learn's
  `check_array` and `functools.partial`). This is
  safe only because the job writes those files itself into a local store; models from an
  untrusted store must not be loaded this way.

## Scoring and the review queue

`python -m claims_lakehouse.ml` scores every eligible period with the selected **full**
models and writes three Gold tables (full recompute each run):

| Table | Grain | Contents |
|---|---|---|
| `gold.ml_policy_score` | one row per eligible period (90,622) | contract id, renewal date and month, cohort (`train_in_sample`, `test_out_of_time`, `immature_2018`), `is_immature`, predicted frequency and severity, expected annual cost, cost decile within cohort, model versions |
| `gold.ml_review_queue` | top expected-cost decile per cohort (9,061 rows) | the same keys and outputs, rank, model versions, a fixed purpose statement |
| `gold.ml_review_queue_summary` | cohort × segment (39 rows) | queued contracts, periods, exposure, expected cost; actual cost for mature cohorts only |

- Queue sizes: 1,531 test periods, 3,168 immature 2018 periods (flagged), 4,362 training
  periods (in-sample, flagged by cohort).
- Privacy: no birth or licence dates, no ages, no bands in the row-level tables. Segment
  detail appears only in the summary, with the existing rule: groups under 10 contracts
  suppressed plus complementary suppression (6 of 39 rows suppressed; smallest published
  group 109 contracts). The row-level tables are internal. They are not deployed on
  Databricks (DD-031), so no Unity Catalog control covers them yet.
- Purpose: a prioritization list for human review. It does not decide claims, accept or
  refuse risks, or set prices, and nothing is triggered from it. Given the caveat above,
  the queue mostly ranks contracts by their recent claim history.
- The ML tables are kept outside the Step 8 Gold table list, so the committed
  reconciliation evidence and its reproduction test are unchanged.

## Limitations

- One anonymized Spanish insurer, 2015–2018; not representative of other insurers or
  countries.
- The prior-period claims pattern is unexplained (above).
- Prior claims use values as extracted in 2019, not as known at each renewal.
- 2018 is immature: claims were still developing at extraction. It is scored and
  monitored, never evaluated; its observed frequency (0.31) is not comparable.
- One out-of-time test half-year (15,317 periods); severity rests on 3,178 periods with
  claims, and a few large claims dominate cost metrics.
- No claim dates: outcomes cannot be cut at a calendar date.
- Not intended for production pricing, underwriting or automated claim decisions.

## Deviations from the earlier plan

[`ml_plan.md`](ml_plan.md) was written before step 9 was specified. Differences:
- Driver and vehicle features are bands, not whole-year values (step 9 requires bands).
- `renewal_year`, `has_second_driver`, `is_new_business`, tenure and the continuous
  vehicle columns are not used: they are not in the approved feature families. The
  planned `renewal_year` test was therefore not run.
- Severity × frequency is the main cost approach; the Tweedie GLM is the alternative.
- The ablation and the first-/later-observed split were added after the prior-period
  pattern was found (approved).

## Reproduce

```powershell
docker build -t claims-lakehouse .
docker run --rm -e SPARK_DRIVER_MEMORY=4g -v "${PWD}:/app" claims-lakehouse python -m claims_lakehouse.ml
docker run --rm claims-lakehouse pytest -q -rs tests/test_ml.py tests/test_ml_spark.py
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs tests/test_ml_realdata.py
```

The first command needs Silver built (`python -m claims_lakehouse.bronze`, `silver`).
Results go to `data/lakehouse/_control/ml_results.json` and `ml_evaluation.md`
(gitignored); `docs/ml_evaluation.md` is a copy of the latter with an introduction.
