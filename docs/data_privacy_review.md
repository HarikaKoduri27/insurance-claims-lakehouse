# Data privacy review

Required before any Gold table is built. Status: **reviewed. Handling below is
approved and applied from Silver onward.**

## What the source contains

The dataset is published as anonymized. It has no names, addresses, document numbers or
licence plates. `ID` is an internal number. It does contain:

| Field | Why it matters |
|---|---|
| `Date_birth` (exact day) | Personal data. A quasi-identifier. |
| `Date_driving_licence` (exact day) | Personal data. A quasi-identifier. |
| Vehicle attributes (registration year, power, cylinder capacity, weight, value) | Together they can single out a vehicle |

## Measured re-identification risk

Share of contracts (one row per contract) that are unique, or fall in a group smaller
than 5, on each attribute combination (from [`data_profile.md`](data_profile.md)):

| Attributes | Unique | Group < 5 |
|---|---|---|
| Exact birth date | 8.23% | 55.80% |
| Exact birth date + licence date | **80.66%** | 99.60% |
| Birth year + licence year + risk type + registration year + power | 69.31% | 98.17% |
| Vehicle attributes only | **53.11%** | 83.63% |
| 10-year age band + 10-year experience band + risk type + area | 0.04% | 0.13% |

Conclusion: exact dates, and exact vehicle attributes, must not reach broadly readable
outputs. Banding brings uniqueness close to zero.

## Handling by layer

| Layer | Personal dates | Vehicle attributes | Access |
|---|---|---|---|
| Raw landing / Bronze | Exact, as published | Exact | Data engineers only. On Databricks: owner and workspace admins (no grants); not masked |
| Silver `policy_period` | **Not stored.** Only derived `age_at_period_start` and `driving_experience_years` | Exact (needed for modelling) | Engineers, data scientists |
| `restricted.policyholder_dates` | Exact | — | Reader group only; a Unity Catalog column mask returns null to everyone else. Deployed reader group: `admins` (see below) |
| Gold, API view, dashboards | `age_band`, `experience_band` only | `vehicle_age_band`, `power_band`, `vehicle_value_band` | Analysts, BI |
| Aggregates | — | — | Groups with fewer than 10 contracts suppressed |

Other controls:
- Raw files are never committed to git, and a CI test enforces it.
- The profile and other docs publish aggregates only. Year ranges are given as 1st–99th
  percentiles, because the true extremes describe single individuals.
- The model uses ages and experience in years, not dates. Feature importance is
  reported on those derived features.

## Deployed controls (Databricks Free Edition, step 12)

The handling above is unchanged. What is actually configured in the workspace, and how
far it was verified, is in [governance](governance.md). In short:

- **Masked:** `restricted.policyholder_dates.birth_date` and `.licence_date`, with
  `workspace.governance.mask_exact_date` (`is_member('admins')`). The planned dedicated
  `pii_reader` group does not exist: Free Edition has one user, and Unity Catalog refuses
  grants to its system groups. The deployed reader group is therefore `admins`, which
  contains the owner, who is also the job's run-as identity.
- **Enforcement tested as the owner only.** The real mask lets the owner through
  (53,450 of 53,450 rows); a deny-all mask on a synthetic table returns NULL even to the
  owner. A non-member was **not** tested, because no second principal exists.
- **Not masked:** exact dates in Bronze, the Bronze quarantine and the raw Volume. They
  are classified `restricted`, tagged, and have no grants, but the owner and workspace
  admins can read them. They are not private to a narrower group than that.
- **No grants applied.** The least-privilege template (published Gold tables only) waits
  for a real analytics group.
- **Tags and comments** classify every table and personal-data column; they contain no
  data values.
- **Lineage** shows exact-date columns flowing only into the restricted table and into
  Silver ages, bands and `row_hash`; nothing from an exact-date column reaches Gold.

Remaining risks (admin bypass, Silver `row_hash` over exact dates, unmasked Bronze) are
listed in [governance](governance.md#residual-risks).

## Licence note

The data is CC BY 4.0. Redistribution would be permitted with attribution, but this
project still chooses not to commit it (DD-002).
