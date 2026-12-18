-- Column masks on the exact birth and driving-licence dates (the only table that stores them
-- as dates). Run with the governance runner after 10_governance_metadata.sql.
--
-- Members of ${pii_reader_group} see the dates; everyone else gets NULL. is_member() is used
-- because Free Edition groups (admins, users) are workspace-local: is_account_group_member()
-- returns false for them (checked in the workspace, docs/governance.md).
--
-- The pipeline reads these columns (sql/silver/04_derive_policy_period.sql derives ages), so
-- the job's run-as identity must be in ${pii_reader_group}. The job's preflight task calls
-- this function and fails the run if it returns NULL, before any table is written.
--
-- Limits (Databricks): time travel is refused on a masked table, and the table owner and
-- workspace admins can drop a mask. CREATE OR REPLACE / SET MASK are rerunnable.

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_exact_date (d DATE)
RETURNS DATE
COMMENT 'Column mask: returns the exact date to members of the authorized group, NULL to everyone else'
RETURN CASE WHEN is_member('${pii_reader_group}') THEN d END;

ALTER TABLE ${catalog}.restricted.policyholder_dates
    ALTER COLUMN birth_date SET MASK ${catalog}.governance.mask_exact_date;

ALTER TABLE ${catalog}.restricted.policyholder_dates
    ALTER COLUMN licence_date SET MASK ${catalog}.governance.mask_exact_date;
