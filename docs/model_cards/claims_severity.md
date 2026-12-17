# Model card: claim severity (`claims_severity`) and expected cost

> **Caveat.** The prior-period claims pattern is an unexplained property of the source
> data. The features are timing-valid, but their predictive performance must not be
> presented as ordinary insurance pricing performance.
>
> **Severity has no demonstrated predictive value.** Neither severity model meaningfully
> beats the flat training-average severity on the test set.

## Summary

| | Primary (`claims_severity`) | Ablation (`claims_severity_ablation`) |
|---|---|---|
| Estimator | Gamma GLM (`GammaRegressor`, log link, alpha 1e-4) | Gamma GLM |
| Selected by | validation slice Jan–Jun 2017 (GLM 2.2292 vs GBM 2.3213 mean Gamma deviance) | validation slice (GLM 2.1953 vs GBM 2.3399) |
| Features | 8 banded / categorical + 4 lagged prior-period features | 8 banded / categorical only |
| Target | `claims_cost / claims_count` (euros per claim, payments + reserves) on periods with ≥ 1 claim, weight `claims_count` | same |

**Zero claims.** Periods without claims carry no severity information and are left out
of the severity fit; they enter the expected cost through the frequency model
(two-stage frequency × severity). A Tweedie GLM (power 1.5) on pure premium is reported
as the single-model alternative.

**Expected cost** = predicted frequency × predicted severity (per exposure-year). The
review queue ranks by this annual figure.

## Intended use

Completing the expected-cost figure used to order a **human review queue** in this
portfolio project. **Not intended for** production pricing, reserving, underwriting,
automated claim decisions or decisions about individuals.

## Data

Same population and split as the [frequency card](claims_frequency.md). One anonymized
Spanish insurer, 2015–2018; not representative of other insurers or countries. Test set:
3,178 periods with claims, 6,186 claims, EUR 2,476,125.66 claim cost. 2018 is immature
and never evaluated.

## Performance (test set, July–December 2017)

**Severity** (mean Gamma deviance, claim-weighted; D² against the training-average
severity of EUR 376.73):

| Model | Deviance | D² |
|---|---|---|
| Training average | 1.8832 | 0 |
| **Primary GLM** | 1.8680 | 0.008 |
| GBM (not selected) | 1.8899 | −0.004 |
| **Ablation GLM** | 1.8822 | 0.0005 |

On first-observed periods both GLMs are worse than the average (D² −0.019 and −0.021);
on later-observed periods the primary GLM reaches D² 0.047. None of this is a useful
improvement.

**Expected cost** (frequency × severity × realized exposure):

| Model | Tweedie dev. (p=1.5) | MAE (EUR) | RMSE (EUR) | A/E |
|---|---|---|---|---|
| Training average | 69.45 | 344.52 | 928.92 | 0.62 |
| **Primary (GLM × GLM)** | 50.28 | 234.67 | 908.66 | 0.93 |
| GBM × GBM (not selected) | 43.82 | 230.94 | 903.16 | 0.91 |
| Tweedie GLM (alternative) | 59.71 | 241.24 | 928.35 | 0.88 |
| **Ablation (GBM freq. × GLM sev.)** | 68.45 | 336.64 | 929.77 | 0.62 |

The expected-cost improvement of the primary model comes from the frequency model (and
so from the prior-period pattern), not from severity. RMSE barely moves for any model:
a few large claims dominate individual costs. In later-observed periods the primary
expected cost has D² 0.445; in first-observed periods it is worse than the average
(−0.025).

## Limitations

- Severity is effectively a constant: do not interpret its coefficients as risk effects.
- Claim cost includes reserves as extracted in 2019; recent periods were still
  developing, and 2018 is immature.
- 3,178 test periods with claims; heavy-tailed costs make all cost metrics unstable.
- Same data, drift and prior-period caveats as the frequency card.

## Ethical and privacy notes

Bands only; no exact personal dates or ages. The queue is a prioritization list for
people to review, not a decision.
