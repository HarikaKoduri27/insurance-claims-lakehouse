# Unity Catalog governance (step 12)

Governance applied to the Databricks Free Edition deployment from
[step 11](databricks_deployment.md): classification, comments, governed tags, a column mask
on the exact personal dates, a least-privilege grant template, and lineage. This page says
what was configured, how each control was checked, and what was **not** verified.

Three kinds of evidence are kept apart on purpose:

| Evidence | Meaning |
|---|---|
| **Executed** | The SQL statement returned `SUCCEEDED`. This alone proves nothing about access. |
| **Inspected** | The configuration was read back from `information_schema`, `DESCRIBE`, or the permissions API. |
| **Enforced** | A query was run and the result showed the control changing what the caller sees. |

## Workspace facts that shape the design

Checked in the workspace before anything was changed:

- **One user** (the workspace owner). No service principals. No account-level groups.
- The only groups are the workspace-local system groups `admins` and `users`. In Unity
  Catalog they appear as `_workspace_admins_workspace_<workspace-id>` and
  `_workspace_users_workspace_<workspace-id>`.
- Unity Catalog **refuses grants to those system groups**
  (`UC_SYSTEM_WORKSPACE_GROUP_PERMISSION_UNSUPPORTED`). There is no principal other than the
  owner that can receive a grant.
- Catalog `workspace` is owned by the admins system group. Its only grant is `USE CATALOG`
  to the workspace users group (a Free Edition default; not changed).
- Every schema, Volume, table and function this project created is owned by the owner user.
  No other grants exist on them.
- `is_member('admins')` is true for the owner; `is_account_group_member('admins')` is false
  (the group is workspace-local).

Because of this, **no second principal was used**. Every access check below ran as the
owner, who is also a workspace admin. See [What was not verified](#what-was-not-verified).

## Supported features in this workspace

Each was probed with throwaway objects (`zz_*`, dropped afterwards):

| Feature | Result |
|---|---|
| Column masks (`ALTER COLUMN … SET MASK`) | Supported and enforced, including for the owner and admins (a deny-all mask returns NULL to the owner) |
| Row filters | Supported (not needed: no row-level restriction rule in this project) |
| Table, column, schema, Volume tags | Supported |
| Governed tags (tag policies, `/api/2.1/tag-policies`) | Supported. Values outside a policy are rejected (`UC_TAG_POLICY_VALUE_NOT_ALLOWED`). System tags `class.date_of_birth` and `class.age` take no value |
| `COMMENT ON TABLE / COLUMN / VOLUME` | Supported |
| `INSERT` / `MERGE` into a masked table | Supported (the pipeline keeps working) |
| `DESCRIBE HISTORY` on a masked table | Supported |
| Time travel on a masked table | **Not supported** (`COLUMN_MASKS_FEATURE_NOT_SUPPORTED.TIME_TRAVEL`). The pipeline never time-travels the restricted table |
| Grants to workspace system groups | **Not supported** (see above) |
| Lineage (`system.access.table_lineage`, `column_lineage`, lineage API) | Available and populated by the job runs |

## Files

Ordered SQL under [`sql/databricks/`](../sql/databricks), run by
[`claims_lakehouse.databricks.governance`](../src/claims_lakehouse/databricks/governance.py)
through the SQL Statement API (Serverless Starter Warehouse):

| File | What it does |
|---|---|
| [`10_governance_metadata.sql`](../sql/databricks/10_governance_metadata.sql) | Creates schema `governance`; comments and `claims_classification` tags on all 23 tables, the 5 schemas and both Volumes; column comments; `claims_personal_data` column tags; system tags `class.date_of_birth` and `class.age` |
| [`20_grants.sql`](../sql/databricks/20_grants.sql) | Least-privilege template: `USE CATALOG`, `USE SCHEMA` on `gold`, `SELECT` on the 6 published tables only, to `${analytics_principal}`; explicit `REVOKE`s on everything else. **Skipped** when `analytics_principal=none` |
| [`30_column_masks.sql`](../sql/databricks/30_column_masks.sql) | Mask function `governance.mask_exact_date` and the masks on `restricted.policyholder_dates.birth_date` and `.licence_date` |
| [`91_verify_governance.sql`](../sql/databricks/91_verify_governance.sql) | Read-only inspection: ownership, masks, tags, comments, non-owner privileges, data counts. Never selects a date value or an owner name |
| [`92_verify_mask_enforcement.sql`](../sql/databricks/92_verify_mask_enforcement.sql) | Enforcement probe on a synthetic two-row table: the real mask, then a deny-all mask; drops both afterwards |
| [`tag_policies/*.json`](../sql/databricks/tag_policies) | Governed tag definitions for `claims_classification` and `claims_personal_data` |

Parameters (`--var`): `catalog` (default `workspace`), `pii_reader_group`,
`analytics_principal`. The runner refuses missing values, account-wide principals
(`account users`, `all users`), names with unexpected characters, and `_workspace_*` system
groups, so an unsafe or ungrantable principal fails before any SQL runs.

## Controls

### Classification and comments

Every table carries `claims_classification` = `restricted`, `internal` or `published`, a
governed tag, so a typo or new value is rejected by the workspace:

| Classification | Tables |
|---|---|
| restricted (exact personal dates) | `bronze.policy_period_raw`, `bronze.policy_period_quarantine`, `silver.policy_period_parse_errors`, `restricted.policyholder_dates`; Volume `landing.raw_files` |
| published (suppressed aggregates, analytics-ready) | `gold.mart_portfolio_monthly`, `mart_segment`, `mart_lapse_retention`, `mart_sensitivity`, `mart_claim_type_sample`, `api_segment_metrics` |
| internal (row-level, no exact dates) | all other Silver and Gold tables, including `gold.fact_policy_period` and the dimensions; Volume `landing.pipeline_state` |

Column tags `claims_personal_data` mark `exact_date` (restricted and Bronze date columns),
`derived_value` (Silver ages, and every `row_hash` computed over exact dates) and `band`
(Silver and Gold bands). Birth-date columns also carry the system tag
`class.date_of_birth`, and the Silver age carries `class.age`. Comments describe content
and handling only; no value from the data appears in any comment or tag (tested).

The classification in SQL is kept equal to `GOVERNED_TABLES` in the runner, and that set is
tested to equal the tables the pipeline actually creates, so a new table cannot be
deployed unclassified without a test failing.

### Column mask on exact dates

```sql
CREATE OR REPLACE FUNCTION workspace.governance.mask_exact_date (d DATE)
RETURNS DATE
RETURN CASE WHEN is_member('admins') THEN d END;   -- pii_reader_group=admins
```

Applied to `restricted.policyholder_dates.birth_date` and `.licence_date`. The deployed
reader group is **`admins`**, because it is the only group in the workspace, and the job's
run-as identity (the owner) must read the exact dates to derive Silver ages. In a
workspace with real groups, `pii_reader_group` would be a dedicated group containing the job's
service principal and nobody else by default.

`is_member` is used rather than `is_account_group_member` because `admins` is a
workspace-local group (the account-level check returns false here). With account groups,
`is_account_group_member` is the better choice.

The job's `preflight` task now checks the mask: it calls the mask function and fails the
run if the run-as identity would get NULL, so a mask change cannot silently feed NULL ages
into Silver.

**Not masked:** the exact dates in `bronze.policy_period_raw`, the Bronze quarantine and
the raw files in the `landing.raw_files` Volume. They are tagged and classified
`restricted` and have no grants, but they are protected only by ownership (see
[Residual risks](#residual-risks)).

### Grants (least privilege)

| Principal | Granted | Status |
|---|---|---|
| Owner user | Owner of all project objects | Existing; no change, no ownership transfer |
| `admins` (system group) | Catalog owner; workspace admin | Existing; cannot be changed or granted in UC |
| `users` (system group) | `USE CATALOG` on `workspace` only | Existing Free Edition default; verified it reaches no project object |
| Analytics principal | `SELECT` on the 6 published Gold tables, `USE SCHEMA gold`, `USE CATALOG` | **Template only, not applied.** No grantable principal exists |

The first apply attempted the template with the workspace users group: all 8 `GRANT`
statements failed with `UC_SYSTEM_WORKSPACE_GROUP_PERMISSION_UNSUPPORTED`, so nothing was
granted. The `REVOKE`s "succeeded" but changed nothing, which is an example of why a
successful statement is not evidence. The runner now refuses `_workspace_*` principals and
supports `analytics_principal=none`, which skips `20_grants.sql`.

No `ALL PRIVILEGES`, `MODIFY`, `CREATE` or ownership change is granted anywhere (tested).

### Lineage

Unity Catalog records lineage from the job runs automatically. Observed in
`system.access.column_lineage`:

- Bronze `date_birth` and `date_driving_licence` → `restricted.policyholder_dates`
  (`birth_date`, `licence_date`, `row_hash`), and → `silver.policy_period`
  (`parse_error_columns`, `row_hash`)
- `restricted.birth_date` → Silver `age_at_period_start`, `age_band`, `row_hash`;
  `restricted.licence_date` → `driving_experience_years`, `experience_band`, `row_hash`
- **No column lineage from an exact-date column to any Gold table.** Gold receives bands.

`system.access.table_lineage` had 211 rows for the workspace at inspection time.

## Deployment

```
# once: governed tags
databricks api post /api/2.1/tag-policies --json @sql/databricks/tag_policies/claims_classification.json -p claims-free
databricks api post /api/2.1/tag-policies --json @sql/databricks/tag_policies/claims_personal_data.json -p claims-free

# apply (rerunnable) and verify
PYTHONPATH=src python -m claims_lakehouse.databricks.governance apply  --profile claims-free --var pii_reader_group=admins --var analytics_principal=none
PYTHONPATH=src python -m claims_lakehouse.databricks.governance verify --profile claims-free --var pii_reader_group=admins --var analytics_principal=none
```

The pipeline creates tables with `CREATE TABLE IF NOT EXISTS` and writes with `MERGE` or
append, so tags, comments and masks survive pipeline runs (checked; see below). A table
that is dropped and recreated needs `apply` again.

## Observed results (2026-12-18)

| Check | Kind | Result |
|---|---|---|
| Apply with `analytics_principal=none` | Executed | 90 of 90 statements succeeded; rerun also 90 of 90 |
| Apply with the users system group | Executed | 8 `GRANT`s failed (`UC_SYSTEM_WORKSPACE_GROUP_PERMISSION_UNSUPPORTED`); nothing granted |
| Masks present on both date columns | Inspected | `information_schema.column_masks` lists `workspace.governance.mask_exact_date` for `birth_date` and `licence_date` |
| Classification and comments | Inspected | Bronze 2 restricted + 1 internal; Silver 1 restricted + 4 internal; Gold 6 published + 8 internal; restricted 1; 0 tables without a comment |
| Personal-data column tags | Inspected | All present as listed above |
| Non-owner privileges on project objects | Inspected | None: no table, schema or Volume grant to anyone but the owner |
| Effective permissions of the users group | Inspected | `databricks grants get-effective`: `USE_CATALOG` on the catalog; nothing on the restricted schema or table, the raw Volume, Bronze, Silver, the fact, a published mart, or the mask function |
| Mask, authorized caller | Enforced | As owner and admin: 53,450 of 53,450 rows show both dates |
| Mask, unauthorized path | Enforced (synthetic) | Synthetic 2-row table: real mask 2 of 2 visible; deny-all mask 0 of 2 visible **to the owner and admin** |
| Pipeline after governance | Enforced | Job run `551628973619268` (redeployed with the preflight mask check) succeeded in 4.9 min: `preflight` reported `exact_date_mask: authorized`, Silver processed 0 batches, Gold changed 0 rows in 14 tables, `verify` 10/10 |
| Metadata survives a pipeline run | Inspected | `verify` rerun after that job: 20 of 20 statements; masks, tags, comments, counts unchanged; deny-all probe again 0 of 2 |
| Data unchanged | Inspected | 105,457 Bronze / 98 quarantine / 105,457 Silver / 53,450 restricted / 105,457 fact rows; premium €33,318,874.23; claims cost €16,186,963.79 |

## What was not verified

- **No second principal.** Nobody but the owner exists, so the real non-member path of
  `mask_exact_date` (a user outside `admins` querying the restricted table) was not run.
  What was shown is that masks are enforced for the owner (the deny-all probe) and that
  the real mask lets the authorized caller through. That the real mask hides dates from a
  non-member follows from the function definition, but it was not observed.
- **Grants were not tested for enforcement.** None could be applied. The grant template
  is checked by offline tests (only `SELECT` on published tables, no broad privileges), not
  in a workspace.
- The "restricted" objects are not shown to be private to anyone except admins: the owner
  and every workspace admin can read them, and admins can drop the masks.

## Residual risks

| Risk | Why it remains | Mitigation |
|---|---|---|
| Exact dates in Bronze and the raw Volume are unmasked | The pipeline reads and writes Bronze as the owner; masking it would add no protection against the owner and would block Bronze time travel and debugging | Classified `restricted`, tagged `exact_date` / `class.date_of_birth`, no grants; would get the same mask or tighter ownership with real groups |
| Admin bypass | Admins own the catalog, can read everything and can drop masks | Inherent to a one-user workspace; with real groups, admins would not be members of the reader group by default, and changes would be audited (`system.access.audit`) |
| No analytics principal | Free Edition with one user offers no grantable principal | Grant template and validation ready; apply with a real group name |
| Silver `row_hash` is computed over exact dates | It is a change-detection hash, not a pseudonym | Tagged `derived_value`; it never reaches Gold; not reversible in practice but not a formal anonymization |
| Silver ages are row-level | Whole-year ages with contract IDs are still personal data | Silver is `internal` with no grants; Gold publishes bands only |
| Mask not tested against a non-member | No second principal | See above; test with a second user before relying on it |

Design rationale: [DD-033](design_decisions.md#dd-033--governance-masks-on-the-restricted-dates-grants-as-a-template-in-a-one-user-workspace).
