# Metric definitions

All amounts are in **euros**. Definitions follow Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0) (DD-012):

- `annual_premium` (source `Premium`): the policy's premium for the annual period, **after
  taxes and including internal and external expenses**. It is **not earned premium**.
- `claims_cost` (source `Cost_claims_year`): **payments plus reserves**, an incurred-like
  claim cost, not paid claims. Recent periods are still developing (claims run-off).

## Populations

Populations are **filters**. No premium or claim cost is ever deleted to build one: the
values of excluded periods stay in Silver and Gold and are reported in their own rows.

| Name | Rows included |
|---|---|
| **All periods** | Every landed (non-quarantined) policy period |
| **Headline** | All periods except the two zero-exposure groups: `lapsed_at_renewal` (DD-010) and `lapse_before_period` (DD-022) |
| **Mature** | `is_mature = true` (period ended by 31/12/2018) |
| **Model** | Mature ∩ Headline ∩ `exposure_years > 0` |

**Zero-exposure groups.** A period has `exposure_years = 0` exactly when it was never at
risk:
- `lapsed_at_renewal`: the contract was terminated on the renewal date, so the period
  never ran;
- `lapse_before_period`: the contract had already lapsed before the period was due to
  begin, so no cover was in force on any day of the period.

Both groups are excluded from the headline claims ratio and from exposure-based model
training. They are kept, flagged and shown in the sensitivities.

Immature periods are never dropped from tables. Metrics on them are labelled
"immature", because their claims are incomplete (DD-009).

## Claims ratio

> **claims_ratio = SUM(claims_cost) / SUM(annual_premium)**, over a population or segment

- Called *claims ratio*, **not** loss ratio. The denominator is the annual premium after
  taxes and including expenses, not earned premium, so the ratio is lower than a
  net-of-expense loss ratio would be. The numerator is incurred-like (payments plus
  reserves) as at the 2019 extraction, so recent periods are still developing. No
  inflation adjustment is made.
- `claims_ratio_headline` uses the Headline population (excludes both zero-exposure
  groups).
- **Sensitivities** are always reported next to the headline, for all periods and for
  the mature subset:

| Population | Excludes |
|---|---|
| `headline_excl_both` | `lapsed_at_renewal` and `lapse_before_period` (headline) |
| `excl_lapsed_at_renewal` | `lapsed_at_renewal` only |
| `excl_lapse_before_period` | `lapse_before_period` only |
| `all_periods` | nothing |
| `only_lapsed_at_renewal`, `only_lapse_before_period` | everything else: shows the premium and cost the exclusions remove |

  Silver already computes these totals (premium, claim cost, claims, exposure, claims
  ratio, frequency) on each run as a reconciliation check
  (`sql/silver/92_metric_sensitivity.sql`, written to
  `_control/silver_metric_sensitivity.csv`). The published Gold metrics will use the
  same population definitions.
- The all-period figure mixes in immature periods and understates claims.
- Context (profile, all landed rows incl. lapsed-at-renewal): portfolio
  SUM(cost)/SUM(premium) = 0.4861. Gold figures will be computed by the pipeline and
  reported from the run.

## Exposure

> **exposure_years = (observed_end_date − period_start_date) / 365.25**, floored at 0

`observed_end_date = least(period_end_date, lapse date inside the period, 2018-12-31)`,
or `period_start_date` (exposure 0) when the period was never at risk: lapsed at
renewal (DD-010) or lapsed before the period began (DD-022).

Why zero for a lapse before the period: exposure is time at risk. A contract that ended
before the period started gave the insurer no risk in that period. A full year of
exposure for it would invent risk time, add exposure with no possible claims, and bias
frequency downward. Its premium and claim cost are still recorded; only exposure is 0.

## Claim frequency

> **frequency = SUM(claims_count) / SUM(exposure_years)**, claims per exposure-year

Also shown as **claims per period** = SUM(claims_count) / COUNT(periods), so the effect
of the exposure adjustment is visible. Reported on Mature ∩ Headline for trends: zero-exposure periods add no exposure, and counting their periods or claims would distort both figures. The sensitivity table shows frequency for each population.

## Severity

> **severity = SUM(claims_cost) / SUM(claims_count)**, average cost per claim

Because the data is aggregated by year, this is cost per claim **averaged within a
policy period**, not per individual claim. Rows with `claims_count = 0` add nothing.

## Pure premium (burning cost)

> **pure_premium = SUM(claims_cost) / SUM(exposure_years)** = frequency × severity

## Claim incidence

> **incidence = COUNT(periods with claims_count > 0) / COUNT(periods)**

## Actual vs. expected (model outputs)

> **AvE = SUM(actual claims_count) / SUM(predicted claims_count)**, and the same for cost

Predicted values come from the frequency and severity models (see [`ml.md`](ml.md)).
AvE > 1 means more claims than the model expected. Expected claims = predicted rate ×
exposure-years; expected cost = predicted rate × predicted severity × exposure-years.

## Policy review queue (not a fraud queue)

**Implemented (step 9):** the top decile of **expected annual cost** (predicted frequency ×
predicted severity, known at the renewal date) within each scoring cohort
(`train_in_sample`, `test_out_of_time`, `immature_2018`), ties broken by contract id. It is
a prioritization list for human review, not a claim, underwriting or pricing decision.
Row-level queue tables carry no personal attributes; the segment summary suppresses groups
under 10 contracts with complementary suppression. See [`ml.md`](ml.md#scoring-and-the-review-queue).

Not implemented: the rule-based flags of the first design (`COST_ABOVE_EXPECTED`,
`CLAIM_AFTER_LAPSE`, `HIGH_COST_TO_PREMIUM`). The approved step 9 scope defined the queue as
the top expected-cost decile instead.

## Disclosure control

Every Gold mart and the API-ready view **suppress groups with fewer than 10 distinct
contracts**: the values become NULL and the row is flagged (`*_suppressed = true`, with a
reason). Complementary cells are suppressed too, so a hidden group cannot be recomputed
from totals or other marts, and an audit proves this before any mart is written
([gold.md](gold.md#suppression), DD-024).

## Implementation

Gold implements these definitions in [`sql/gold/05_marts.sql`](../sql/gold/05_marts.sql):
`headline_*` columns use the Headline population, `zero_exposure_*` keep the excluded
groups' premium and cost visible, and `mart_sensitivity` reports the six sensitivity
populations for all and mature periods. Silver computes the same totals as a check
(`sql/silver/92_metric_sensitivity.sql`), and Gold reconciles to them on every run.

## Scope

One Spanish motor portfolio, Nov 2015 – Dec 2018. Figures do not generalize to other
insurers, markets, products or periods.
