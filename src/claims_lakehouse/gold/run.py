"""Gold runner: Silver -> star schema, suppressed marts and API-ready view, via SQL.

Execution order (sql/gold/):
  00_create_tables        create the Gold tables if missing
  01_dimensions           renewal month, contract (SCD2), vehicle and driver bands, codes
  02_fact_policy_period   fact source view + grain guard (checked here before the MERGE)
  03_merge_fact           MERGE the fact
  04_cells                published cells, primary + complementary suppression
  -- disclosure audit (gold/disclosure.py): no mart is written if it fails --
  05_marts                portfolio by month, segments, lapse/retention, sensitivity, sample
  06_api_segment_metrics  API-ready view contract
  90/91                   reconciliation and cross-foot

Gold is recomputed from Silver on every run; every write is a hash-guarded MERGE, so a
rerun rewrites nothing.
"""

from __future__ import annotations

import csv
import json
import os
from decimal import Decimal
from pathlib import Path

from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.config import Settings
from claims_lakehouse.gold.disclosure import DisclosureError, audit_spark
from claims_lakehouse.silver.sql_runner import run_file, sql_dir

MIN_CONTRACTS = 10

GOLD_TABLES = {
    "t_dim_renewal_month": "dim_renewal_month",
    "t_dim_contract": "dim_contract",
    "t_dim_vehicle_band": "dim_vehicle_band",
    "t_dim_driver_band": "dim_driver_band",
    "t_dim_area": "dim_area",
    "t_dim_channel": "dim_channel",
    "t_dim_risk_type": "dim_risk_type",
    "t_fact_policy_period": "fact_policy_period",
    "t_mart_portfolio_monthly": "mart_portfolio_monthly",
    "t_mart_segment": "mart_segment",
    "t_mart_lapse_retention": "mart_lapse_retention",
    "t_mart_sensitivity": "mart_sensitivity",
    "t_mart_claim_type_sample": "mart_claim_type_sample",
    "t_api_segment_metrics": "api_segment_metrics",
}

SILVER_INPUTS = {
    "t_policy_period": "policy_period",
    "t_silver_dim_contract": "dim_contract_scd2",
    "t_claim_type_sample": "claim_type_sample",
}

# Exposure components included in each approved population (metric_definitions.md).
POPULATIONS = {
    "headline_excl_both": ("at_risk",),
    "excl_lapsed_at_renewal": ("at_risk", "lapse_before_period"),
    "excl_lapse_before_period": ("at_risk", "lapsed_at_renewal"),
    "all_periods": ("at_risk", "lapsed_at_renewal", "lapse_before_period"),
    "only_lapsed_at_renewal": ("lapsed_at_renewal",),
    "only_lapse_before_period": ("lapse_before_period",),
}


class GoldError(RuntimeError):
    pass


def targets(settings: Settings) -> dict[str, Target]:
    out = {k: Target.named(settings, settings.gold_schema, n) for k, n in GOLD_TABLES.items()}
    out.update(
        {k: Target.named(settings, settings.silver_schema, n) for k, n in SILVER_INPUTS.items()}
    )
    return out


def params_for(settings: Settings, tables: dict[str, Target], min_contracts: int) -> dict:
    params = {key: t.sql_ref for key, t in tables.items()}
    params["data_cutoff"] = settings.data_cutoff.isoformat()
    params["min_contracts"] = str(int(min_contracts))
    return params


def run(settings: Settings, spark=None, min_contracts: int = MIN_CONTRACTS) -> dict:
    from claims_lakehouse.bronze.spark_io import get_spark

    spark = spark or get_spark(settings)
    tables = targets(settings)
    for key in SILVER_INPUTS:
        if not tables[key].exists(spark):
            raise GoldError(f"Silver table missing: {tables[key].fqn} (run Silver first)")
    params = params_for(settings, tables, min_contracts)
    sql = sql_dir() / "gold"

    run_file(spark, sql / "00_create_tables.sql", params)
    before = {key: _latest_version(spark, tables[key]) for key in GOLD_TABLES}

    run_file(spark, sql / "01_dimensions.sql", params)
    guard = run_file(spark, sql / "02_fact_policy_period.sql", params).collect()[0].asDict()
    if not (
        guard["fact_rows"] == guard["silver_rows"] == guard["fact_keys"]
        and guard["missing_contract_version"] == 0
    ):
        raise GoldError(f"fact grain check failed (SCD2 join dropped or multiplied rows): {guard}")
    run_file(spark, sql / "03_merge_fact.sql", params)

    run_file(spark, sql / "04_cells.sql", params)
    audit = audit_spark(spark, min_contracts)
    if not audit["ok"]:
        raise DisclosureError(f"suppressed groups would be recoverable; marts not written: {audit}")
    run_file(spark, sql / "05_marts.sql", params)
    run_file(spark, sql / "06_api_segment_metrics.sql", params)

    report = reconcile(spark, settings, params)
    report["fact_guard"] = guard
    report["disclosure_audit"] = audit
    report["writes_this_run"] = {
        GOLD_TABLES[key]: _writes_since(spark, tables[key], before[key]) for key in GOLD_TABLES
    }
    report["summary"]["balanced"] = report["summary"]["balanced"] and audit["ok"]
    write_reports(settings.lakehouse_dir / "_control", report)
    return report


def reconcile(spark, settings: Settings, params: dict) -> dict:
    sql = sql_dir()
    s = run_file(spark, sql / "gold" / "90_reconciliation.sql", params).collect()[0].asDict()
    crossfoot = [
        r.asDict() for r in run_file(spark, sql / "gold" / "91_crossfoot.sql", params).collect()
    ]
    sensitivity = _sensitivity_ties(spark, params, targets(settings))

    s["crossfoot_checks"] = len(crossfoot)
    s["crossfoot_failures"] = sum(1 for r in crossfoot if not r["totals_tie"])
    s["sensitivity_checks"] = len(sensitivity)
    s["sensitivity_failures"] = sum(1 for r in sensitivity if not r["ties"])
    s["balanced"] = (
        s["fact_rows"] == s["silver_rows"] == s["fact_keys"]
        and s["fact_missing_contract_version"] == 0
        and s["fact_orphan_contract_version"] == 0
        and s["fact_orphan_vehicle_band"] == 0
        and s["fact_orphan_driver_band"] == 0
        and s["fact_orphan_renewal_month"] == 0
        and s["fact_annual_premium"] == s["silver_annual_premium"]
        and s["fact_claims_cost"] == s["silver_claims_cost"]
        and s["fact_claims_count"] == s["silver_claims_count"]
        and s["fact_exposure_years"] == s["silver_exposure_years"]
        and s["fact_zero_group_with_exposure"] == 0
        and s["fact_flag_mismatches"] == 0
        and s["months_mixed_maturity"] == 0
        and s["immature_rows_before_2018"] == 0
        and s["dim_contract_rows"] == s["silver_dim_contract_rows"]
        and s["crossfoot_failures"] == 0
        and s["sensitivity_failures"] == 0
    )
    return {"summary": s, "crossfoot": crossfoot, "sensitivity_vs_silver": sensitivity}


def _sensitivity_ties(spark, params: dict, tables: dict[str, Target]) -> list[dict]:
    """Gold population totals (from the raw cells) and the published mart rows vs the
    Silver sensitivity totals (sql/silver/92_metric_sensitivity.sql)."""
    silver = {
        (r["scope"], r["population"]): r.asDict()
        for r in run_file(
            spark, sql_dir() / "silver" / "92_metric_sensitivity.sql", params
        ).collect()
    }
    components = {
        (r["cell_scope"], r["cell_key"]): r.asDict()
        for r in spark.table("gold_cells").where("mart = 'sensitivity'").collect()
    }
    published = {
        (r["period_scope"], r["population"]): r.asDict()
        for r in tables["t_mart_sensitivity"].read(spark).collect()
    }
    out = []
    for scope in ("all", "mature"):
        for population, includes in POPULATIONS.items():
            parts = [components[(scope, c)] for c in includes if (scope, c) in components]
            gold = {
                "periods": sum(p["periods"] for p in parts),
                "annual_premium": sum((p["annual_premium"] for p in parts), Decimal(0)),
                "claims_cost": sum((p["claims_cost"] for p in parts), Decimal(0)),
                "exposure_years": round(sum(p["exposure_years"] for p in parts), 2),
            }
            ref = silver.get((scope, population))
            ref_vals = (
                {
                    "periods": ref["periods"],
                    "annual_premium": ref["annual_premium"],
                    "claims_cost": ref["claims_cost"],
                    "exposure_years": round(ref["exposure_years"], 2),
                }
                if ref
                else {
                    "periods": 0,
                    "annual_premium": Decimal(0),
                    "claims_cost": Decimal(0),
                    "exposure_years": 0.0,
                }  # fmt: skip
            )
            mart = published.get((scope, population), {})
            mart_ok = bool(mart) and (
                mart["suppressed"]
                or (
                    mart["periods"] == ref_vals["periods"]
                    and mart["annual_premium"] == ref_vals["annual_premium"]
                    and mart["claims_cost"] == ref_vals["claims_cost"]
                )
            )
            out.append(
                {
                    "scope": scope,
                    "population": population,
                    "gold": gold,
                    "silver": ref_vals,
                    "mart_suppressed": mart.get("suppressed"),
                    "ties": gold == ref_vals and mart_ok,
                }
            )
    return out


def _latest_version(spark, target: Target) -> int:
    rows = spark.sql(f"DESCRIBE HISTORY {target.sql_ref} LIMIT 1").collect()
    return int(rows[0]["version"]) if rows else -1


def _writes_since(spark, target: Target, version: int) -> dict:
    """Rows inserted, updated and deleted by this run's commits (Delta history)."""
    history = (
        spark.sql(f"DESCRIBE HISTORY {target.sql_ref}").where(f"version > {version}").collect()
    )
    totals = {"commits": len(history), "inserted": 0, "updated": 0, "deleted": 0}
    for h in history:
        metrics = h["operationMetrics"] or {}
        totals["inserted"] += int(metrics.get("numTargetRowsInserted", 0))
        totals["updated"] += int(metrics.get("numTargetRowsUpdated", 0))
        totals["deleted"] += int(metrics.get("numTargetRowsDeleted", 0))
    return totals


def write_reports(control: Path, report: dict) -> None:
    control.mkdir(parents=True, exist_ok=True)
    tmp = control / "gold_reconciliation.json.tmp"
    tmp.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, control / "gold_reconciliation.json")
    rows = report["crossfoot"]
    tmp = control / "gold_crossfoot.csv.tmp"
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else ["mart_table"])
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, control / "gold_crossfoot.csv")
