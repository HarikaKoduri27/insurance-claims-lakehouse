# Databricks SQL dashboard (step 13)

An AI/BI (Lakeview) dashboard over the **published Gold marts only**, deployed with the
Asset Bundle to the Databricks Free Edition workspace from [step 11](databricks_deployment.md)
and validated there on 2026-12-18. It shows the portfolio's claims ratio, frequency and
severity, monthly trends, segments, and lapse and retention. Mature and immature periods
are always kept apart, and suppressed groups stay hidden.

**Not visually verified.** No browser was available to me, so I have **not seen the
dashboard rendered** and no screenshots were taken. Everything below that is marked as
validated was checked through the API and the SQL warehouse (see [Validation](#validation)).
Whether each widget renders as intended, including colours and number formats, still
needs a look in the workspace UI.

## Architecture

```
Gold marts (published)            sql/dashboard/*.sql            databricks/dashboards/
mart_sensitivity          ──►     6 dataset queries      ──►     claims_portfolio.lvdash.json
mart_portfolio_monthly            (SQLFluff, tests)              (built by dashboard.py)
mart_segment                                                            │
mart_lapse_retention                                     resources/claims_dashboard.dashboard.yml
                                                                        │ databricks bundle deploy
                                                                        ▼
                                                   AI/BI dashboard, Serverless Starter Warehouse,
                                                   published with embed_credentials = false
```

- Each dataset is one SQL file in [`sql/dashboard/`](../sql/dashboard), linted by SQLFluff
  with the rest of the project's SQL.
- [`claims_lakehouse.databricks.dashboard`](../src/claims_lakehouse/databricks/dashboard.py)
  builds the exported definition,
  [`databricks/dashboards/claims_portfolio.lvdash.json`](../databricks/dashboards/claims_portfolio.lvdash.json),
  from those files. A test fails if the committed file is not the build of the SQL.
- The bundle resource [`claims_dashboard.dashboard.yml`](../resources/claims_dashboard.dashboard.yml)
  deploys that file. The warehouse is looked up by name, so no warehouse ID is stored in
  the repository.
- **`embed_credentials: false`.** Viewers run every query with their own Unity Catalog
  permissions. With embedded credentials, a viewer would query as the publisher (the
  workspace owner), and the dashboard could widen access beyond the
  [governance](governance.md) model.

## Gold tables used

| Table | Classification | Used for |
|---|---|---|
| `gold.mart_sensitivity` | published | Mature headline KPIs; population sensitivities |
| `gold.mart_portfolio_monthly` | published | Monthly trends; mature vs immature comparison |
| `gold.mart_segment` | published | Segment analysis (risk type, area, channel, age band) |
| `gold.mart_lapse_retention` | published | Monthly lapse and retention |

No other source is read: no fact, dimension, Silver, Bronze, restricted table, Volume or
file. `gold.mart_claim_type_sample` (a labelled sample) and `gold.api_segment_metrics` (a
union of the marts above) are not used.

## Metric definitions

From [metric definitions](metric_definitions.md) and [Gold](gold.md), unchanged:

| Metric | Definition |
|---|---|
| Claims ratio | SUM(claims cost) / SUM(annual premium). Not a loss ratio: the premium is after taxes and includes expenses, and is not earned premium |
| Claim frequency | SUM(claims) / SUM(exposure-years) |
| Claim severity | SUM(claims cost) / SUM(claims): the average cost per claim within a policy period |
| Claims cost | Payments plus reserves at the 2019 extract (incurred-like) |
| Retention rate | Periods in force / periods offered. *Offered* = every policy period due at the renewal month; *in force* = not lapsed at renewal or before the period began (`mart_lapse_retention`) |
| In-period lapse rate | Periods lapsed during the period / periods in force |
| Headline population | All periods except the two zero-exposure groups (lapsed at renewal, lapsed before the period) |
| Mature | Period ended by 2018-12-31 (renewals Nov 2015 to Dec 2017). Immature = 2018 renewals |

**Contracts vs policy periods.** The KPI counts **policy periods**. Gold publishes
distinct contracts only per cell (month or segment), and a contract renews once a year,
so adding monthly contract counts would count the same contract more than once.

**Retention by segment** applies the `mart_lapse_retention` definition to the segment mart:
`headline_periods / all_periods` from the same published row. It is NULL if either group
in the row is suppressed. The in-period lapse rate is **not published by segment** in Gold,
so it is shown by month only.

## Pages and tiles

### 1. Portfolio overview

| Tile | Type | Dataset | Content |
|---|---|---|---|
| Header | text | — | Scope, premium and cost bases, the three ratio definitions, "mature periods only" |
| Policy periods (mature) | counter | `kpi_mature_headline` | 58,940 |
| Annual premium (mature) | counter | same | €18.55M (EUR, compact) |
| Claims cost (mature) | counter | same | €13.87M |
| Claims ratio (mature) | counter | same | 74.8% |
| Claim frequency (mature) | counter | same | 0.634 claims per exposure-year |
| Claim severity (mature) | counter | same | €380.73 |
| Mature vs immature | text | — | The immature-period note (below) |
| Headline population by maturity | table | `maturity_comparison` | Mature and **IMMATURE: 2018 renewals, claims still developing**, side by side |
| Population sensitivities | text + table | `metric_sensitivity` | The six populations for all and mature periods, with status |

### 2. Monthly performance

A renewal-month date-range filter, then:
- annual premium by month (bar chart);
- claims cost by month (bar chart);
- claims ratio, frequency and severity by month (line charts).

All five use the Headline population, and immature months are drawn in grey.

### 3. Segment analysis

Single-select filters for **segment** (default `risk_type`) and **maturity** (default
`mature`). Bar charts show claims ratio, frequency, severity and retention by segment value,
grouped (never stacked), with immature in grey. A detail table shows every published
segment row with its status.

### 4. Lapse and retention

A text box with the denominators, and a date-range filter. Line charts show the retention
rate and the in-period lapse rate by renewal month, plus a detail table (offered, in force,
not in force, both rates, lapse-split status).

## Maturity treatment

- **Headline KPIs are mature only.** They come from `mart_sensitivity`, scope `mature`,
  population `headline_excl_both`. No 2018 renewal enters them, and validation checks this.
- **Immature figures are shown separately**, in the comparison table, labelled
  "IMMATURE: 2018 renewals, claims still developing".
- **Grey for immature.** Every chart colours by `maturity` with a fixed mapping: mature
  `#1F6FB2`, immature `#9E9E9E`.
- **A visible note on every page:** *Immature periods (2018 renewals, grey) have incomplete
  claims development: their claims cost is payments plus reserves at the 2019 extract and
  is still growing. They are never included in the mature headline KPIs.* The lapse page
  adds that lapses after 2018-12-31 are not yet observed.
- The segment page defaults to `mature`. Choosing `immature` shows 2018 values in grey.
  If the filter is cleared, both maturities appear side by side, never added together.

## Suppression and privacy

- **Suppression is preserved, not reapplied.** Gold already hides groups under 10
  contracts plus complementary groups (DD-024). The dashboard shows published values as
  they are: a suppressed value stays empty (NULL), and status columns say `suppressed`.
- **No zero-filling:** no `coalesce`, `ifnull` or `nvl` in any dataset (tested).
- **No re-aggregation in tiles.** Every widget query is `disaggregated: true`, so a tile
  plots published rows and never sums across them. The one dataset that sums months
  (`maturity_comparison`) returns NULL for a whole group if any month in it is suppressed.
- **Filters cannot expose anything.** They only select published rows by `segment_type`,
  `maturity` or `renewal_month_start`. No filter changes how a value is computed.
- **No drill-through.** There are no links, no HTML in tables, and no row-level dataset.
- **No personal or identifying data.** Datasets select no contract ID, exact date
  (birth, licence, period start or end, lapse), row hash or landing reference (tested).
  `renewal_month_start` is the first day of the renewal month, used as a chart axis.
- **Access.** The dashboard object is visible only to its owner and workspace admins
  (inherited `CAN_MANAGE`), and it is not shared. With `embed_credentials: false`, anyone
  it is shared with later still needs `SELECT` on the four marts. Unity Catalog masks,
  tags and grants from step 12 are unchanged.

What is currently suppressed in these marts (live, 2026-12-18): the in-period lapse split
for renewal months **2018-10 and 2018-11** (`below_min_contracts`). Their retention rate is
published, and their in-period lapse rate is empty. No monthly, segment or sensitivity
headline group is suppressed.

## Deployment and refresh

```
# 1. rebuild the definition after changing sql/dashboard/*.sql or dashboard.py
PYTHONPATH=src python -m claims_lakehouse.databricks.dashboard build

# 2. deploy with the bundle (also deploys the job) and publish without embedded credentials
databricks bundle deploy -t free -p <profile>
databricks lakeview publish <dashboard-id> --warehouse-id <warehouse-id> --embed-credentials=false -p <profile>

# 3. validate the deployed dashboard against the warehouse
PYTHONPATH=src python -m claims_lakehouse.databricks.dashboard validate --profile <profile>
```

- Find the dashboard ID with `databricks bundle summary -t free -p <profile>`.
- In development mode, the dashboard is named `[dev <your user>] Motor claims portfolio (Gold)`.
- In the workspace, open it from **Dashboards** in the sidebar, or from the bundle folder
  under your user's `.bundle/insurance_claims_lakehouse/free/` path.
- **Refresh:** the dashboard has no schedule. Queries run when the dashboard is opened or
  refreshed, and read the marts as the last pipeline run left them.
- **Catalog:** the definition is built for catalog `workspace`. Use `--catalog` with
  `build` and `validate` for another catalog.

## Validation

Run on 2026-12-18 against the deployed and published dashboard. Output of
`dashboard validate` (identifiers omitted):

| Check | Result |
|---|---|
| Deployed definition equals the repository build | True |
| Published version embeds credentials | False |
| Every dataset executes on the warehouse | 6 of 6 SUCCEEDED: 1, 2, 37, 30, 37 and 12 rows |
| Every dataset reads published Gold marts only | Yes (sources listed per dataset) |
| Every widget field exists in its dataset's result schema | Yes |
| No forbidden column in any result schema | Yes |
| Mature KPIs = sum of mature months in `mart_portfolio_monthly` | Periods 58,940; premium €18,554,239.43; cost €13,871,078.37; claims 36,433; claims ratio 0.747596 vs 0.7475962; frequency 0.633658 vs 0.6336579; severity €380.73 vs €380.728 |
| Mature + immature = all-period headline (`mart_sensitivity`) | 58,940 + 31,682 = 90,622 periods; €18,554,239.43 + €9,761,657.81 = €28,315,897.24 |
| Every 2018 month labelled immature, no other month | Yes (monthly and lapse datasets) |
| Suppressed lapse splits empty, published ones present | 2 suppressed and empty; 35 published and present |
| Governance and data unchanged (step 12 `verify`, after deployment) | 20 of 20 statements; masks on both date columns; 0 tables without comment; 105,457 Bronze / Silver / fact rows; premium €33,318,874.23; claims cost €16,186,963.79 |
| Dashboard object access | Owner and admins only (inherited) |

Offline tests: [`tests/test_databricks_dashboard.py`](../tests/test_databricks_dashboard.py)
covers Gold-only sources, the metric formulas, mature-only KPIs, grey immature series,
suppression handling, no identifier or date columns, the layout grid, the bundle resource,
and checks that the validators catch planted violations.

**Found during deployment:** Lakeview joins text-box lines without separators, so headings
merged into paragraphs on the first deploy. Each line now ends with a newline, and a test
checks this.

## Screenshots

**None.** No browser or screen-capture tool was available in the session that built the
dashboard, and making or mocking up images would misrepresent the deployed dashboard. To
add them:
1. Open the published dashboard.
2. Capture each page.
3. Check that no workspace URL, user name or email (including the `[dev <user>]` prefix),
   or other identifier is visible.
4. Save the images under `docs/assets/dashboard/`.

## Free Edition limitations

- **One user, no grantable principal** ([governance](governance.md)). The dashboard
  cannot be shared with an analytics group; no other principal exists that could open it.
- **Serverless Starter Warehouse only.** No schedules or subscriptions were set up.
- **Development mode** prefixes the dashboard name with the deploying user.
- **No API to render a dashboard to an image** was used. Visual checks need the UI.
