"""Silver runner: Bronze batches not yet merged -> Silver tables, via the SQL files.

Execution order (sql/silver/):
  00_create_tables             create the Silver tables if missing
  01_stage_policy_period       type, clean and deduplicate the new Bronze rows
  02_merge_policyholder_dates  exact dates -> restricted table (MERGE)
  03_combine_policy_period     all periods of the affected contracts
  04_derive_policy_period      derived attributes, bands, exposure, prior_* features
  05_merge_policy_period       CDC MERGE on (contract_id, period_start_date); parse errors
  06_dim_contract_scd2         SCD Type 2 versions of the affected contracts (MERGE)
  07_claim_type_sample         deduplicated claim-type sample (MERGE, every run)
  08_log_batches               mark the batches as merged
  90/91_reconciliation         recount Bronze vs Silver
"""

from __future__ import annotations

import csv
import json
import os
from pathlib import Path

from claims_lakehouse.bronze.plan import (
    CLAIM_TYPE_SAMPLE_RAW,
    POLICY_PERIOD_QUARANTINE,
    POLICY_PERIOD_RAW,
)
from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.config import Settings
from claims_lakehouse.silver.sql_runner import run_file, sql_dir

POLICY_PERIOD_FILES = (
    "01_stage_policy_period.sql",
    "02_merge_policyholder_dates.sql",
    "03_combine_policy_period.sql",
    "04_derive_policy_period.sql",
    "05_merge_policy_period.sql",
    "06_dim_contract_scd2.sql",
)

OPTIONAL_BRONZE = {
    "t_bronze_quarantine": "batch_id string",
    "t_bronze_claim_type_sample": (
        "id string, cost_claims_year string, cost_claims_by_type string, claims_type string, "
        "record_origin string, batch_id string"
    ),
}

SILVER_TABLES = {
    "t_policy_period": ("silver", "policy_period"),
    "t_policyholder_dates": ("restricted", "policyholder_dates"),
    "t_parse_errors": ("silver", "policy_period_parse_errors"),
    "t_dim_contract": ("silver", "dim_contract_scd2"),
    "t_claim_type_sample": ("silver", "claim_type_sample"),
    "t_batch_log": ("silver", "batch_log"),
}


def targets(settings: Settings) -> dict[str, Target]:
    schemas = {"silver": settings.silver_schema, "restricted": settings.restricted_schema}
    out = {
        key: Target.named(settings, schemas[layer], name)
        for key, (layer, name) in SILVER_TABLES.items()
    }
    out["t_bronze_policy_period"] = Target.for_table(settings, POLICY_PERIOD_RAW)
    out["t_bronze_quarantine"] = Target.for_table(settings, POLICY_PERIOD_QUARANTINE)
    out["t_bronze_claim_type_sample"] = Target.for_table(settings, CLAIM_TYPE_SAMPLE_RAW)
    return out


def params_for(settings: Settings, tables: dict[str, Target]) -> dict[str, str]:
    params = {key: t.sql_ref for key, t in tables.items()}
    params["data_cutoff"] = settings.data_cutoff.isoformat()
    return params


def run(settings: Settings, spark=None) -> dict:
    from claims_lakehouse.bronze.spark_io import get_spark

    spark = spark or get_spark(settings)
    tables = targets(settings)
    if not tables["t_bronze_policy_period"].exists(spark):
        raise RuntimeError(
            f"Bronze table missing: {tables['t_bronze_policy_period'].fqn} (run Bronze first)"
        )
    params = params_for(settings, tables)
    # Bronze creates the quarantine and sample tables only when it has rows for them.
    for key, schema in OPTIONAL_BRONZE.items():
        if not tables[key].exists(spark):
            view = f"empty_{key}"
            spark.createDataFrame([], schema).createOrReplaceTempView(view)
            params[key] = view
    sql = sql_dir() / "silver"

    run_file(spark, sql / "00_create_tables.sql", params)

    bronze_batches = {
        r["batch_id"]
        for r in tables["t_bronze_policy_period"]
        .read(spark)
        .select("batch_id")
        .distinct()
        .collect()
    }
    done = {r["batch_id"] for r in tables["t_batch_log"].read(spark).select("batch_id").collect()}
    new_batches = sorted(bronze_batches - done)

    if new_batches:
        spark.createDataFrame(
            [(b,) for b in new_batches], "batch_id string"
        ).createOrReplaceTempView("silver_input_batches")
        for name in POLICY_PERIOD_FILES:
            run_file(spark, sql / name, params)
    run_file(spark, sql / "07_claim_type_sample.sql", params)
    if new_batches:
        run_file(spark, sql / "08_log_batches.sql", params)

    report = reconcile(spark, settings, params)
    report["run"] = {"batches_processed_this_run": new_batches}
    return report


def reconcile(spark, settings: Settings, params: dict[str, str]) -> dict:
    sql = sql_dir() / "silver"
    summary = run_file(spark, sql / "90_reconciliation.sql", params).collect()[0].asDict()
    by_batch = [
        r.asDict()
        for r in run_file(spark, sql / "91_reconciliation_by_batch.sql", params).collect()
    ]
    s = summary
    s["superseded_versions"] = s["bronze_rows_valid_key"] - s["bronze_distinct_keys"]
    s["equation"] = "bronze_rows_processed = silver_rows + superseded_versions + parse_error_rows"
    s["balanced"] = (
        s["bronze_rows_processed"]
        == s["silver_rows"] + s["superseded_versions"] + s["parse_error_rows"]
        and s["silver_rows"] == s["bronze_distinct_keys"]
        and s["dim_current_versions"] == s["dim_contracts"] == s["silver_contracts"]
        and s["restricted_date_rows"] == s["silver_contracts"]
        and s["sample_source_rows_represented"] == s["sample_bronze_rows"]
    )
    s["sample_duplicates_removed"] = s["sample_bronze_rows"] - s["sample_silver_rows"]
    sensitivity = [
        r.asDict() for r in run_file(spark, sql / "92_metric_sensitivity.sql", params).collect()
    ]
    report = {"summary": s, "batches": by_batch, "metric_sensitivity": sensitivity}
    write_reports(settings.lakehouse_dir / "_control", report)
    return report


def write_reports(control: Path, report: dict) -> None:
    control.mkdir(parents=True, exist_ok=True)
    tmp = control / "silver_reconciliation.json.tmp"
    tmp.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, control / "silver_reconciliation.json")
    tmp = control / "silver_reconciliation_by_batch.csv.tmp"
    rows = report["batches"]
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else ["batch_id"])
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, control / "silver_reconciliation_by_batch.csv")
    rows = report.get("metric_sensitivity", [])
    if rows:
        tmp = control / "silver_metric_sensitivity.csv.tmp"
        with tmp.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, control / "silver_metric_sensitivity.csv")
