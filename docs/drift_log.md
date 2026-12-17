# Drift log

Observed shifts in the source data. Each entry states what was measured. A cause is
recorded only when there is evidence for it.

## DRIFT-001 · 2016→2017 frequency change: a measured composition effect

*Rewritten in step 9. The first version described a step change around November 2016
renewals with no breakdown by observed period.*

**What changed.** Exposure-weighted claim frequency of mature eligible periods (headline
population, exposure > 0) fell from **0.809** (2016 renewals) to **0.441** (2017
renewals), a change of **−0.368** claims per exposure-year.

**The breakdown.** Each policy period is either the 1st, 2nd or 3rd+ period of its
contract **observed in the data**. The data begins with November 2015 renewals, so almost
every 2016 period is a contract's first observed period, while 2017 contains many
second and some third periods.

| Renewal year | Observed period | Exposure share | Exposure-years | Claims | Frequency |
|---|---|---|---|---|---|
| 2016 | 1st | 90.0% | 23,160.92 | 19,866 | 0.858 |
| 2016 | 2nd | 10.0% | 2,574.04 | 958 | 0.372 |
| 2017 | 1st | 32.7% | 9,185.89 | 6,742 | 0.734 |
| 2017 | 2nd | 59.9% | 16,809.09 | 5,293 | 0.315 |
| 2017 | 3rd+ | 7.3% | 2,059.83 | 339 | 0.165 |

A shift-share split of the −0.368 change (exact: the parts add up to the total):

| Part | Definition | Value | Share of change |
|---|---|---|---|
| Mix | change in exposure shares, at 2016 frequencies | −0.305 | 83% |
| Within groups | change in frequencies, at 2017 shares | −0.063 | 17% |

So most of the 2016→2017 change comes from the changing mix of first-, second- and
third-observed periods. A smaller fall remains within the groups (first-observed: 0.858
→ 0.734; second-observed: 0.372 → 0.315).

By renewal half-year (eligible periods; 2018 is immature and not comparable):

| Half | 1st observed | 2nd observed | 3rd+ observed |
|---|---|---|---|
| 2015-H2 | 0.873 | – | – |
| 2016-H1 | 0.872 | – | – |
| 2016-H2 | 0.840 | 0.372 | – |
| 2017-H1 | 0.775 | 0.336 | – |
| 2017-H2 (test) | 0.701 | 0.291 | 0.165 |

**Why later periods claim so much less.** Unknown. In the raw source, a period after a
claim-free period has any claim only 1.5% of the time, against 33.5% after two claims and
66.3% after three or more ([ml.md](ml.md#the-prior-period-claims-pattern)). This is an
unexplained property of the source data. It may come from how the dataset was built or
extracted, but no documentation available here says so, and no cause is assumed. The
residual within-group fall is likewise unexplained.

**Feature drift.** Population stability (PSI, train → test) is ≤ 0.012 for every banded
feature (age, experience, risk type, area, channel, vehicle age, power, fuel), so the
rating-factor mix is stable. It is large for `prior_periods_observed` (2.07) and
`prior_policies_in_force` (0.64): the same composition shift.

**Handling.**
- No adjustment of the data.
- Models: the approved primary features include the prior-period features, which absorb
  most of the shift (test A/E 0.90). An ablation without them over-predicts the test set
  (A/E 0.58), because its training years are dominated by high-frequency first-observed
  periods. Both are reported; see [ml_evaluation.md](ml_evaluation.md).
- Every metric is also reported separately for first- and later-observed periods.
- Reproduced from `ml_results.json` (`drift.composition_2016_vs_2017`,
  `drift.by_renewal_half_and_observation`).

## DRIFT-002 · Immature 2018 periods

Not drift in risk but incomplete observation. See
[DD-009](design_decisions.md#dd-009--maturity-flag-and-the-evaluation-population).
