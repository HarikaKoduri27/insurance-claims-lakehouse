# Model card: claim frequency (`claims_frequency`)

> **Caveat.** The prior-period claims pattern is an unexplained property of the source
> data. The features are timing-valid, but their predictive performance must not be
> presented as ordinary insurance pricing performance. The ablation model
> (`claims_frequency_ablation`) is the more defensible comparison with ordinary rating
> factors.

## Summary

| | Primary (`claims_frequency`) | Ablation (`claims_frequency_ablation`) |
|---|---|---|
| Estimator | Poisson GLM (`PoissonRegressor`, log link, alpha 1e-4) | Poisson gradient boosting (`HistGradientBoostingRegressor`, 300 iterations, 15 leaves, min 500 per leaf) |
| Selected by | validation slice Jan–Jun 2017 (GLM 0.8988 vs GBM 0.9427 mean Poisson deviance) | validation slice (GBM 1.7799 vs GLM 1.7994) |
| Features | 8 banded / categorical + 4 lagged prior-period features | the 8 banded / categorical features only |
| Target | claims per exposure-year; `sample_weight = exposure_years` (equivalent to a log-exposure offset) | same |
| Registry | local MLflow, alias `selected` | local MLflow, alias `selected` |
| Seed | 20170701 | 20170701 |

Features, timing and exclusions: [ml_features.md](../ml_features.md). Method and full
results: [ml.md](../ml.md), [ml_evaluation.md](../ml_evaluation.md).

## Intended use

Ranking eligible policy periods by expected claim count for a **human review queue** and
for portfolio monitoring in this portfolio project.

**Not intended for** production pricing, underwriting, automated claim decisions, or any
decision about an individual. No fraud labels exist; this is not a fraud model.

## Data

- One anonymized Spanish motor insurer, renewals November 2015 – December 2018
  (Mendeley, DOI 10.17632/5cxyb5fp4f.2, CC BY 4.0). Not representative of all insurers or
  countries.
- Training: renewals 2015-11 → 2017-06, 43,623 periods, 42,526.17 exposure-years, 30,247
  claims. Test: renewals 2017-07 → 2017-12, 15,317 periods, 14,970.16 exposure-years,
  6,186 claims. Mature periods, headline population, exposure > 0 only.
- 2018 periods are **immature** (claims still developing at the 2019 extract): scored and
  flagged, never used for training or evaluation.

## Performance (test set, July–December 2017)

| Model | Mean Poisson deviance | D² vs training average | Actual / expected |
|---|---|---|---|
| Training-average rate | 1.6298 | 0 | 0.58 |
| **Primary (full GLM)** | 0.9142 | 0.44 | 0.90 |
| Full GBM (not selected) | 0.8392 | 0.49 | 0.80 |
| **Ablation (GBM)** | 1.5558 | 0.05 | 0.58 |
| Ablation GLM (not selected) | 1.5659 | 0.04 | 0.59 |

- The full GBM did better than the selected GLM on the test set. It lost on validation,
  so under the rule fixed in advance the GLM remains selected.
- By stratum (D² of the primary GLM): first-observed periods 0.009, later-observed 0.689.
  Ablation GBM: 0.014 and 0.064. The primary model's gain sits almost entirely in
  later-observed periods, i.e. in the prior-period pattern.
- Calibration: the primary model's lowest test deciles are badly under-predicted (decile 1:
  54 claims vs 2.1 expected); after a claim-free period its predictions are too close to
  zero. The ablation over-predicts every decile (A/E 0.49–0.64) because the training years
  hold far more high-frequency first-observed periods than the test half-year.
- Ranking statistics (normalized Gini) and segment A/E are in
  [ml_evaluation.md](../ml_evaluation.md); they are not headlined because of the caveat.

## Observed drift

Exposure-weighted frequency fell from 0.81 (2016 renewals) to 0.44 (2017). About 83% of
that change is a shift in the mix of first-, second- and third-observed periods; the rest
is a smaller fall within each group. Why later periods claim so much less is unknown
([DRIFT-001](../drift_log.md)).

## Limitations

- Unexplained prior-period claims pattern (above).
- Prior claim counts and costs use 2019-extract values, not values known at each renewal.
- One out-of-time half-year of test data; segment results for small groups are noisy.
- No claim dates, so outcomes cannot be cut at a calendar date; training outcomes overlap
  the test periods in time.
- 2018 is immature; its observed frequency is not an accuracy measure.

## Ethical and privacy notes

Uses bands only: no exact birth or licence dates and no whole-year ages. Row-level score
tables carry no personal attributes; segment summaries suppress groups under 10
contracts (with complementary suppression). The model reproduces patterns of one
insurer's historic data and should not be used to treat individuals differently.
