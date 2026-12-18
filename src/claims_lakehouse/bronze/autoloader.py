"""Databricks Bronze entry point: Auto Loader (``cloudFiles``) into Unity Catalog tables.

STATUS: run on Databricks Free Edition on 2026-12-18 (see
docs/databricks_deployment.md, "First workspace run"). Everything below the stream
source is shared with the local runner and tested there: ``ingest.handle_microbatch``
(schema gate, exact-string parsing, audit columns, idempotent Delta append, checkpoint).
Only the ``cloudFiles`` source and the Unity Catalog table names are Databricks-specific.

Called by the Lakeflow Job task ``claims-lakehouse-task bronze``
(``claims_lakehouse.databricks.tasks``), which builds the settings from job parameters:
LANDING_DIR=/Volumes/<catalog>/landing/raw_files and
CHECKPOINT_DIR=/Volumes/<catalog>/landing/pipeline_state/checkpoints.
"""

from __future__ import annotations

from pathlib import Path

from claims_lakehouse.bronze.ingest import reconcile, run_streams
from claims_lakehouse.config import Settings


def main(spark, settings: Settings | None = None) -> dict:
    settings = settings or Settings.from_env(dotenv_path=None)
    if settings.run_target != "databricks":
        raise RuntimeError("autoloader.main needs RUN_TARGET=databricks")
    # Unity Catalog Volumes are mounted at /Volumes/... and are readable as local paths
    # (for _batch.json and checksum checks) and as stream paths.
    landing = str(settings.landing_dir)
    log = run_streams(
        spark,
        settings,
        source_format="cloudFiles",
        landing_uri=landing,
        landing_root=Path(landing),
        checkpoint_uri=str(settings.checkpoint_dir),
    )
    report = reconcile(spark, settings)
    report["runs"] = log
    return report
