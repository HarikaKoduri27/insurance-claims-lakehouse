-- Databricks workspace setup: schemas and Volumes for the Lakeflow Job.
-- STATUS: run on the Free Edition workspace on 2026-12-18. Run by hand in the Databricks SQL
-- editor, as the workspace owner, before the first deployment (docs/databricks_deployment.md).
--
-- Catalog: 'workspace' (the default catalog of a Free Edition workspace). If you use a
-- different catalog, replace every 'workspace.' below and pass --var catalog=<name>.
--
-- Schemas and Volumes are created here, by hand, and NOT as bundle resources:
-- 'databricks bundle destroy' would otherwise drop them together with the data in them.
-- Everything is IF NOT EXISTS, so rerunning this script changes nothing.

CREATE SCHEMA IF NOT EXISTS workspace.landing
COMMENT 'Volumes: uploaded landed files and pipeline state (checkpoints, reports)';

CREATE SCHEMA IF NOT EXISTS workspace.bronze
COMMENT 'Bronze: exact source strings plus audit and lineage columns';

CREATE SCHEMA IF NOT EXISTS workspace.silver
COMMENT 'Silver: typed policy periods, SCD2 contract history, batch log';

CREATE SCHEMA IF NOT EXISTS workspace.restricted
COMMENT 'Restricted: exact birth and licence dates. Do not grant to anyone else';

CREATE SCHEMA IF NOT EXISTS workspace.gold
COMMENT 'Gold: star schema and suppressed marts (bands only)';

-- Managed Volumes (Unity Catalog chooses the storage; Free Edition has default storage).
CREATE VOLUME IF NOT EXISTS workspace.landing.raw_files
COMMENT 'Landed renewal-month batches uploaded from the local data/landing/ folder';

CREATE VOLUME IF NOT EXISTS workspace.landing.pipeline_state
COMMENT 'Auto Loader checkpoints, Bronze checkpoint state and stage reconciliation reports';
