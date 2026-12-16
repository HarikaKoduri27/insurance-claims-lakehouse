# Drift log

Observed shifts in the source data. Each entry states what was measured. A cause is
recorded only when there is evidence for it.

## DRIFT-001 · Claim frequency step change around November 2016 renewals

**Observed.** Mature periods only (`Date_next_renewal <= 2018-12-31`):

| Measure | Renewals 2015 | Renewals 2016 | Renewals 2017 |
|---|---|---|---|
| Claims per period | ~0.71 | ~0.66 | ~0.37 |
| Share of periods with any claim | 30.0% | 28.3% | 17.8% |
| Claims per claiming period | 2.37 | 2.35 | 2.07 |
| Mean cost per claiming period (euros) | 873 | 872 | 824 |

By renewal month, claims per period stay between 0.65 and 0.76 from January to
October 2016, then drop to 0.51 (Nov 2016), 0.46 (Dec 2016) and 0.33–0.45 for every
month of 2017. The same 24,248 contracts with both a 2016 and a 2017 period average
0.743 claims in 2016 and 0.233 in 2017.

The drop appears in every segment checked: risk type (vans 0.96 → 0.51, cars
0.67 → 0.37, motorbikes 0.23 → 0.16), distribution channel, area, payment method,
and both new business and renewals.

**Cause.** Unknown. The source documentation available here does not explain it, and
none is assumed.

**Handling.**
- Shown as a trend in the frequency dashboard. No adjustment is made.
- Renewal year is a candidate model feature. It is kept only if it improves held-out
  deviance, and the README says whether it did.
- The drift check (PSI on features, and on predicted vs. observed frequency) is
  expected to flag this shift. A flag here confirms the check works; it is not a defect.

## DRIFT-002 · Immature 2018 periods

Not drift in risk but incomplete observation. See
[DD-009](design_decisions.md#dd-009--maturity-flag-and-the-evaluation-population).
