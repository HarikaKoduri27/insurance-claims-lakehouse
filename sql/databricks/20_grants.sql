-- Least-privilege grants. Run with the governance runner (principals are passed at run time
-- and validated; none is written here).
--
-- Design (docs/governance.md):
--   * ${analytics_principal} may read the six published, suppressed Gold marts. Nothing else.
--   * The Gold fact, all dimensions, Bronze, Silver, restricted, the governance schema and both
--     Volumes get no grants: only their owner (the deploying user, who also runs the job) and
--     workspace admins (owners of the catalog) can read them.
--   * No ALL PRIVILEGES, no ownership transfer, nothing to account-wide principals.
-- GRANT and REVOKE are idempotent, so rerunning this file changes nothing. The REVOKE
-- statements make sure the analytics principal never keeps access to non-published objects.

GRANT USE CATALOG ON CATALOG ${catalog} TO `${analytics_principal}`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.gold TO `${analytics_principal}`;

GRANT SELECT ON TABLE ${catalog}.gold.mart_portfolio_monthly TO `${analytics_principal}`;
GRANT SELECT ON TABLE ${catalog}.gold.mart_segment TO `${analytics_principal}`;
GRANT SELECT ON TABLE ${catalog}.gold.mart_lapse_retention TO `${analytics_principal}`;
GRANT SELECT ON TABLE ${catalog}.gold.mart_sensitivity TO `${analytics_principal}`;
GRANT SELECT ON TABLE ${catalog}.gold.mart_claim_type_sample TO `${analytics_principal}`;
GRANT SELECT ON TABLE ${catalog}.gold.api_segment_metrics TO `${analytics_principal}`;

REVOKE ALL PRIVILEGES ON TABLE ${catalog}.gold.fact_policy_period FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON TABLE ${catalog}.gold.dim_contract FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON SCHEMA ${catalog}.restricted FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON TABLE ${catalog}.restricted.policyholder_dates FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON SCHEMA ${catalog}.bronze FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON SCHEMA ${catalog}.silver FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON SCHEMA ${catalog}.landing FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON SCHEMA ${catalog}.governance FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON VOLUME ${catalog}.landing.raw_files FROM `${analytics_principal}`;
REVOKE ALL PRIVILEGES ON VOLUME ${catalog}.landing.pipeline_state FROM `${analytics_principal}`;
