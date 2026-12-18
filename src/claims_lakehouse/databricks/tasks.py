"""Lakeflow Job task entry point: ``claims-lakehouse-task <stage> [options]``.

STATUS: run on Databricks Free Edition on 2026-12-18 (docs/databricks_deployment.md).

One console script serves every task of the job in ``resources/claims_pipeline.job.yml``;
the first argument names the stage:

    preflight  landed files, landing ledger and target schemas are present, and the job
               identity passes the exact-date column mask if one is installed (no writes)
    bronze     Auto Loader (cloudFiles, availableNow) from the landing Volume into Bronze
    silver     Bronze -> Silver (sql/silver, DD-022 exposure rules, SCD2, restricted dates)
    gold       Silver -> Gold (sql/gold, small-group suppression, disclosure audit)
    verify     every stage report balanced, and the layers agree with each other

Every stage calls the existing runner unchanged and raises if its reconciliation is not
balanced, so the task (and the rest of the job) fails instead of reporting success.

Settings come from the arguments only: ``.env`` and local defaults are never read on
Databricks, so a workspace run cannot pick up local paths by accident.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from claims_lakehouse.config import Settings

STAGES = ("preflight", "bronze", "silver", "gold", "verify")
REPORTS = {
    "bronze": "bronze_reconciliation.json",
    "silver": "silver_reconciliation.json",
    "gold": "gold_reconciliation.json",
}


class StageFailed(RuntimeError):
    """A stage ran but its checks did not pass; the job task must fail."""


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="claims-lakehouse-task")
    p.add_argument("stage", choices=STAGES)
    p.add_argument("--catalog", required=True, help="Unity Catalog catalog, e.g. workspace")
    p.add_argument("--landing-dir", required=True, help="/Volumes/<catalog>/<schema>/<volume>")
    p.add_argument("--state-dir", required=True, help="Volume folder for checkpoints + reports")
    p.add_argument("--sql-dir", required=True, help="the bundle's synced sql/ folder")
    p.add_argument("--bronze-schema", default="bronze")
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--restricted-schema", default="restricted")
    p.add_argument("--gold-schema", default="gold")
    return p.parse_args(argv)


def settings_from_args(args: argparse.Namespace) -> Settings:
    for name, value in (("--landing-dir", args.landing_dir), ("--state-dir", args.state_dir)):
        if not value.startswith("/Volumes/"):
            raise StageFailed(f"{name} must be a Unity Catalog Volume path, got {value!r}")
    state = args.state_dir.rstrip("/")
    return Settings.from_env(
        env={
            "RUN_TARGET": "databricks",
            "STORAGE": "volume",
            "UC_CATALOG": args.catalog,
            "BRONZE_SCHEMA": args.bronze_schema,
            "SILVER_SCHEMA": args.silver_schema,
            "RESTRICTED_SCHEMA": args.restricted_schema,
            "GOLD_SCHEMA": args.gold_schema,
            "LANDING_DIR": args.landing_dir.rstrip("/"),
            "LAKEHOUSE_DIR": f"{state}/lakehouse",
            "CHECKPOINT_DIR": f"{state}/checkpoints",
        },
        dotenv_path=None,
    )


def load_reports(control: Path) -> dict[str, dict]:
    missing = [name for name in REPORTS.values() if not (control / name).is_file()]
    if missing:
        raise StageFailed(f"stage reports missing in {control}: {missing}")
    return {
        stage: json.loads((control / name).read_text(encoding="utf-8"))
        for stage, name in REPORTS.items()
    }


def cross_layer_checks(reports: dict[str, dict]) -> list[dict]:
    """Checks across the three stage reports. Engine-free, so it is tested in CI."""
    b = reports["bronze"]["summary"]
    s = reports["silver"]["summary"]
    g = reports["gold"]["summary"]
    audit = reports["gold"].get("disclosure_audit", {})

    def check(name: str, ok: bool, detail: str) -> dict:
        return {"check": name, "ok": bool(ok), "detail": detail}

    return [
        check("bronze balanced", b["balanced"], b["equation"]),
        check("silver balanced", s["balanced"], s["equation"]),
        check("gold balanced", g["balanced"], "fact grain, crossfoot, sensitivity, audit"),
        check("gold disclosure audit", audit.get("ok") is True, "no suppressed group recoverable"),
        check(
            "bronze rows = silver input",
            b["bronze_rows"] == s["bronze_rows_total"],
            f"{b['bronze_rows']} vs {s['bronze_rows_total']}",
        ),
        check(
            "silver rows = gold fact rows",
            s["silver_rows"] == g["silver_rows"] == g["fact_rows"],
            f"{s['silver_rows']} / {g['silver_rows']} / {g['fact_rows']}",
        ),
        check(
            "premium silver = gold",
            s["premium_total"] == g["silver_annual_premium"] == g["fact_annual_premium"],
            f"{s['premium_total']} / {g['fact_annual_premium']}",
        ),
        check(
            "claims cost silver = gold",
            s["claims_cost_total"] == g["silver_claims_cost"] == g["fact_claims_cost"],
            f"{s['claims_cost_total']} / {g['fact_claims_cost']}",
        ),
        check(
            "zero-exposure rows silver = gold (DD-022)",
            s["zero_exposure_rows"] == g["fact_zero_exposure_rows"],
            f"{s['zero_exposure_rows']} vs {g['fact_zero_exposure_rows']}",
        ),
        check(
            "quarantine landed = bronze",
            b["landing_quarantined_rows"] == b["bronze_quarantine_rows"],
            f"{b['landing_quarantined_rows']} vs {b['bronze_quarantine_rows']}",
        ),
    ]


def preflight(spark, settings: Settings) -> dict:
    """Read-only: fail early, before any table is written."""
    problems: list[str] = []
    control = settings.landing_dir / "_control"
    for name in ("batch_ledger.json", "reconciliation_summary.json"):
        if not (control / name).is_file():
            problems.append(f"missing {control / name} (upload the landed files first)")
    summary_path = control / "reconciliation_summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        if not summary.get("balanced"):
            problems.append("landing reconciliation_summary.json is not balanced")
    if not any((settings.landing_dir / "policy_period").glob("*/*/_batch.json")):
        problems.append(f"no landed batches under {settings.landing_dir / 'policy_period'}")
    for schema in (
        settings.bronze_schema,
        settings.silver_schema,
        settings.restricted_schema,
        settings.gold_schema,
    ):
        if not spark.catalog.databaseExists(f"{settings.uc_catalog}.{schema}"):
            problems.append(f"schema {settings.uc_catalog}.{schema} does not exist")
    mask = exact_date_mask_status(spark, settings)
    if mask == "masked for this identity":
        problems.append(
            f"the job identity is not authorized by {settings.uc_catalog}.{MASK_FUNCTION}: "
            "Silver would derive NULL ages from the masked restricted dates (docs/governance.md)"
        )
    if problems:
        raise StageFailed("preflight failed:\n  " + "\n  ".join(problems))
    return {"preflight": "ok", "landing_dir": str(settings.landing_dir), "exact_date_mask": mask}


MASK_FUNCTION = "governance.mask_exact_date"  # sql/databricks/30_column_masks.sql


def exact_date_mask_status(spark, settings: Settings) -> str:
    """Whether the restricted-date mask (step 12) lets this identity see exact dates.

    Silver reads restricted.policyholder_dates to derive whole-year ages. Under a column
    mask, an unauthorized run-as identity would read NULL dates and write NULL ages without
    any error, so preflight calls the mask function itself, as the job's identity.
    """
    fn = f"{settings.uc_catalog}.{MASK_FUNCTION}"
    if not spark.catalog.functionExists(fn):
        return "not installed"
    value = spark.sql(f"SELECT {fn}(DATE'2000-01-01') AS v").first()["v"]
    return "authorized" if value is not None else "masked for this identity"


def run_stage(stage: str, settings: Settings, spark) -> dict:
    if stage == "preflight":
        return preflight(spark, settings)
    if stage == "bronze":
        from claims_lakehouse.bronze.autoloader import main as bronze_main

        report = bronze_main(spark, settings)
    elif stage == "silver":
        from claims_lakehouse.silver.run import run as silver_run

        report = silver_run(settings, spark)
    elif stage == "gold":
        from claims_lakehouse.gold.run import run as gold_run

        report = gold_run(settings, spark)
    else:
        checks = cross_layer_checks(load_reports(settings.lakehouse_dir / "_control"))
        failed = [c for c in checks if not c["ok"]]
        if failed:
            raise StageFailed(f"verify failed: {failed}")
        return {"verify": "ok", "checks": checks}
    summary = report["summary"]
    if not summary.get("balanced"):
        raise StageFailed(f"{stage} reconciliation is not balanced: {summary}")
    return {stage: "balanced", "this_run": this_run(stage, report), "summary": summary}


def this_run(stage: str, report: dict) -> dict:
    """What the run changed: all zero on an idempotent rerun."""
    if stage == "bronze":
        runs = report.get("runs") or []
        return {"files_ingested": sum(1 for r in runs if r.get("status") == "ingested")}
    if stage == "silver":
        return {
            "batches_processed": len(report.get("run", {}).get("batches_processed_this_run", []))
        }
    return {"writes": report.get("writes_this_run", {})}


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    settings = settings_from_args(args)
    # The wheel carries Python only; the SQL files come from the bundle's synced folder.
    os.environ["SQL_DIR"] = args.sql_dir
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    result = run_stage(args.stage, settings, spark)
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
