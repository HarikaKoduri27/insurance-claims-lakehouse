-- Mask enforcement probe on SYNTHETIC dates (no project data). Run with the governance
-- runner: ... verify (after 91_verify_governance.sql).
--
-- What it shows, as the identity running it:
--   a) the real mask function, applied to a table, returns the dates to an authorized caller;
--   b) a mask that authorizes nobody returns NULL even to the table owner and workspace admins,
--      so Unity Catalog applies masks at query time regardless of ownership or admin rights.
-- What it cannot show: the result for a real non-member of the authorized group. That needs a
-- second principal (docs/governance.md, "Second-principal verification").
-- The probe objects are dropped at the end.

CREATE OR REPLACE TABLE ${catalog}.governance.zz_mask_probe (id INT, d DATE)
COMMENT 'Temporary mask probe with synthetic dates; dropped by the same script';

INSERT INTO ${catalog}.governance.zz_mask_probe VALUES
    (1, DATE '1970-01-01'),
    (2, DATE '1985-06-15');

CREATE OR REPLACE FUNCTION ${catalog}.governance.zz_mask_deny_all (d DATE)
RETURNS DATE
COMMENT 'Probe only: a mask that authorizes nobody'
RETURN CASE WHEN false THEN d END;

ALTER TABLE ${catalog}.governance.zz_mask_probe
    ALTER COLUMN d SET MASK ${catalog}.governance.mask_exact_date;

SELECT
    'real mask, caller' AS probe,
    count(*) AS n_rows,
    count(d) AS n_visible
FROM ${catalog}.governance.zz_mask_probe;

ALTER TABLE ${catalog}.governance.zz_mask_probe
    ALTER COLUMN d SET MASK ${catalog}.governance.zz_mask_deny_all;

SELECT
    'deny-all mask, owner and admin' AS probe,
    count(*) AS n_rows,
    count(d) AS n_visible
FROM ${catalog}.governance.zz_mask_probe;

DROP TABLE ${catalog}.governance.zz_mask_probe;

DROP FUNCTION ${catalog}.governance.zz_mask_deny_all;
