# Metric definitions

All amounts are in **euros**. Definitions follow Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0) (DD-012):

- `annual_premium` (source `Premium`): the policy's premium for the annual period, **after
  taxes and including internal and external expenses**. It is **not earned premium**.
- `claims_cost` (source `Cost_claims_year`): **payments plus reserves**, an incurred-like
  claim cost, not paid claims. Recent periods are still developing (claims run-off).

## Populations

| Name | Rows included |
|---|---|
| **All periods** | Every landed (non-quarantined) policy period |
| **Headline** | All periods except `lapsed_at_renewal` |
| **Mature** | `is_mature = true` (period ended by 31/12/2018) |
| **Model** | Mature ∩ Headline ∩ `exposure_years > 0` |

Immature periods are never dropped from tables. Metrics on them are labelled
"immature", because their claims are incomplete (DD-009).

## Claims ratio

> **claims_ratio = SUM(claims_cost) / SUM(annual_premium)**, over a segment

- Called *claims ratio*, **not** loss ratio. The denominator is the annual premium after
  taxes and including expenses, not earned premium, so the ratio is lower than a
  net-of-expense loss ratio would be. The numerator is incurred-like (payments plus
  reserves) as at the 2019 extraction, so recent periods are still developing. No
  inflation adjustment is made.
- Always published as a pair:
  - `claims_ratio_headline`: Headline population (excludes `lapsed_at_renewal`).
  - `claims_ratio_all`: All periods (includes `lapsed_at_renewal`).
- Both pairs are also given for the **mature** subset. The all-period figure mixes in
  immature periods and understates claims.
- Context (profile, all landed rows incl. lapsed-at-renewal): portfolio
  SUM(cost)/SUM(premium) = 0.4861. Gold figures will be computed by the pipeline and
  reported from the run.

## Exposure

> **exposure_years = (observed_end_date − period_start_date) / 365.25**, floored at 0

`observed_end_date = least(period_end_date, lapse date inside the period, 2018-12-31)`.
Lapsed-at-renewal periods have exposure 0 (DD-010).

## Claim frequency

> **frequency = SUM(claims_count) / SUM(exposure_years)**, claims per exposure-year

Also shown as **claims per period** = SUM(claims_count) / COUNT(periods), so the effect
of the exposure adjustment is visible. Reported on the Mature population for trends.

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

Predicted values come from the frequency and cost models (see [`ml_plan.md`](ml_plan.md)).
AvE > 1 means more claims than the model expected.

## Policy review queue (not a fraud queue)

A period enters the queue when at least one documented rule fires:

| Rule code | Condition |
|---|---|
| `COST_ABOVE_EXPECTED` | Mature period, actual cost > 3 × predicted cost and actual cost > 1,000 euros |
| `CLAIM_AFTER_LAPSE` | Claim cost > 0 and `lapsed_at_renewal` |
| `HIGH_COST_TO_PREMIUM` | `claims_cost > 10 × annual_premium` |

Thresholds are starting points, to be reported with the volume each one flags. The queue
contains no personal data (banded attributes only).

## Disclosure control

Every Gold aggregate, dashboard query and API output **suppresses groups with fewer than
10 distinct contracts**: metrics become null and the row is marked `suppressed = true`.

## Scope

One Spanish motor portfolio, Nov 2015 – Dec 2018. Figures do not generalize to other
insurers, markets, products or periods.
