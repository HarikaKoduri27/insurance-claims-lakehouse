"""End-to-end reconciliation (step 8): source -> landing -> Bronze -> Silver -> Gold.

``build`` runs the whole pipeline in a fresh work directory, runs it a second time to
measure idempotency, reads every layer's own reconciliation report, adds the checks
no single layer can make (money totals at each stage, SCD2 integrity, leakage,
privacy), and returns an aggregate-only evidence dict. Nothing here is typed by hand:
every number comes from the files and tables the pipeline produced.
"""

from __future__ import annotations

import csv
import hashlib
import json
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

from claims_lakehouse.bronze import ingest
from claims_lakehouse.bronze.plan import TABLES as BRONZE_TABLES
from claims_lakehouse.bronze.plan import Checkpoint
from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.config import Settings
from claims_lakehouse.gold import run as gold
from claims_lakehouse.land import replay
from claims_lakehouse.silver import features
from claims_lakehouse.silver import run as silver
from claims_lakehouse.silver.sql_runner import run_file, sql_dir

SCHEMA_VERSION = 1
CONTENT = (
    "Aggregate-only end-to-end reconciliation evidence: counts, euro totals, exposure "
    "totals, statuses and check results. No record-level data, identifiers or personal dates."
)
EXACT_DATE_COLUMNS = ("birth", "licence", "date_birth", "date_driving_licence")
AGE_COLUMNS = ("age_at_period_start", "driving_experience_years", "vehicle_age_years")
EMPTY_OPTIONAL = {
    "t_bronze_quarantine": "premium string, cost_claims_year string",
    "t_bronze_claim_type_sample": "cost_claims_by_type string",
}
NOT_IMPLEMENTED = [
    (
        "Unity Catalog grants, column masks, row filters and tags",
        "Configured and tested in a Databricks workspace",
        "Not configured: tables use UC-style names only",
        "docs/data_privacy_review.md",
    ),
    (
        "Auto Loader ingestion on Databricks",
        "Bronze ingestion run with cloudFiles in a workspace",
        "Entry point written (bronze/autoloader.py), never run on Databricks",
        "docs/bronze.md",
    ),
    (
        "Databricks deployment and job orchestration",
        "Asset Bundle deployed; Lakeflow Job with retries and alerts",
        "Not built; the pipeline runs locally and in Docker only",
        "README.md status table",
    ),
]


# ------------------------------------------------------------------ helpers


def _dec(v) -> Decimal:
    return v if isinstance(v, Decimal) else Decimal(str(v))


def _money(v) -> str:
    return f"{_dec(v).quantize(Decimal('0.01'))}"


def _parse_money(value: str | None) -> Decimal | None:
    if value is None or value.strip() in ("", "NA"):
        return None
    try:
        return Decimal(value.strip())
    except InvalidOperation:
        return None


def csv_money_totals(path: Path, columns: tuple[str, ...]) -> dict:
    """Row count and sums of money columns of a semicolon CSV (aggregates only)."""
    totals = dict.fromkeys(columns, Decimal(0))
    rows = unparsed = 0
    with path.open(encoding="utf-8-sig", newline="") as fh:
        for rec in csv.DictReader(fh, delimiter=replay.DELIMITER):
            rows += 1
            bad = False
            for col in columns:
                value = _parse_money(rec.get(col))
                if value is None:
                    bad = True
                else:
                    totals[col] += value
            unparsed += bad
    return {"rows": rows, "unparsed_rows": unparsed, **{c: totals[c] for c in columns}}


def _merge(a: dict, b: dict) -> dict:
    return {k: a.get(k, 0) + b.get(k, 0) for k in set(a) | set(b)}


def _hash_tree(root: Path, skip: str = "_control") -> tuple[int, str]:
    """Number of files and one digest over their relative paths and bytes."""
    digest = hashlib.sha256()
    files = sorted(p for p in root.rglob("*") if p.is_file() and skip not in p.parts)
    for p in files:
        digest.update(p.relative_to(root).as_posix().encode())
        digest.update(hashlib.sha256(p.read_bytes()).digest())
    return len(files), digest.hexdigest()


def _versions(spark, targets: dict[str, Target]) -> dict[str, int]:
    return {k: gold.latest_version(spark, t) for k, t in targets.items() if t.exists(spark)}


def _gate(gid, check, expected, actual, ok, evidence) -> dict:
    return {
        "gate": gid,
        "check": check,
        "expected": expected,
        "actual": actual,
        "status": "PASS" if ok else "FAIL",
        "evidence": evidence,
    }


# ------------------------------------------------------------------ pipeline


def run_pipeline(settings: Settings, spark, **land_kw) -> dict:
    land = replay.run(settings, **land_kw)
    bronze = ingest.run(settings, spark=spark)
    slv = silver.run(settings, spark=spark)
    gld = gold.run(settings, spark=spark)
    return {"land": land, "bronze": bronze, "silver": slv, "gold": gld}


def build(
    settings: Settings,
    spark=None,
    source_path: Path | None = None,
    sample_path: Path | None = None,
    record_origin: str = "source",
) -> dict:
    from claims_lakehouse.bronze.spark_io import get_spark

    spark = spark or get_spark(settings)
    land_kw = {
        "record_origin": record_origin,
        "source_path": source_path,
        "sample_path": sample_path,
    }
    source = source_path or settings.raw_dir / replay.MAIN_FILE
    sample = sample_path or settings.raw_dir / replay.SAMPLE_FILE

    first = run_pipeline(settings, spark, **land_kw)

    # ---- idempotency: snapshot, rerun everything, compare
    bronze_t = {t.name: Target.for_table(settings, t) for t in BRONZE_TABLES}
    silver_t = {k: v for k, v in silver.targets(settings).items() if not k.startswith("t_bronze")}
    files_before = _hash_tree(settings.landing_dir)
    ledger_before = replay.load_ledger(settings.landing_dir)
    bronze_v = _versions(spark, bronze_t)
    silver_v = _versions(spark, silver_t)
    second = run_pipeline(settings, spark, **land_kw)
    files_after = _hash_tree(settings.landing_dir)

    tables = gold.targets(settings)
    params = {
        **silver.params_for(settings, silver.targets(settings)),
        **gold.params_for(settings, tables, gold.MIN_CONTRACTS),
    }
    # Bronze creates the quarantine and sample tables only when it has rows for them.
    for key, schema in EMPTY_OPTIONAL.items():
        if not silver.targets(settings)[key].exists(spark):
            spark.createDataFrame([], schema).createOrReplaceTempView(f"e2e_empty_{key}")
            params[key] = f"e2e_empty_{key}"
    checks = (
        run_file(spark, sql_dir() / "reconcile" / "90_e2e_checks.sql", params).collect()[0].asDict()
    )

    ev = {
        "schema_version": SCHEMA_VERSION,
        "content": CONTENT,
        "record_origin": record_origin,
        "data_cutoff": settings.data_cutoff.isoformat(),
        "min_contracts": gold.MIN_CONTRACTS,
    }
    ls, bs, ss, gs = (
        first["land"]["summary"],
        first["bronze"]["summary"],
        first["silver"]["summary"],
        first["gold"]["summary"],
    )

    # ---- source and landing money totals (parsed from the files themselves)
    money_cols = ("Premium", "Cost_claims_year")
    src = csv_money_totals(source, money_cols)
    manifest = settings.data_dir / "manifest.json"
    sha_ok = None
    if manifest.is_file() and record_origin == "source":
        expected = {
            f["file"]: f["sha256"] for f in json.loads(manifest.read_text("utf-8"))["files"]
        }
        sha_ok = expected.get(source.name) == ls["source_sha256"]
    ledger = replay.load_ledger(settings.landing_dir)
    pp = sorted(
        (b for b in ledger["batches"].values() if b["dataset"] == "policy_period"),
        key=lambda b: (b["renewal_year"], b["renewal_month"]),
    )
    landed = {"rows": 0, "unparsed_rows": 0, "Premium": Decimal(0), "Cost_claims_year": Decimal(0)}
    quar = dict(landed)
    for b in pp:
        bdir = replay.batch_dir(settings.landing_dir, b["renewal_year"], b["renewal_month"])
        landed = _merge(landed, csv_money_totals(bdir / b["landed_file"], money_cols))
        if b.get("quarantine_file"):
            qdir = replay.quarantine_dir(
                settings.landing_dir, b["renewal_year"], b["renewal_month"]
            )
            quar = _merge(quar, csv_money_totals(qdir / b["quarantine_file"], money_cols))
    src_sample = csv_money_totals(sample, ("Cost_claims_by_type",))
    sample_meta = next(b for b in ledger["batches"].values() if b["dataset"] == "claim_type_sample")
    land_sample = csv_money_totals(
        settings.landing_dir
        / "claim_type_sample"
        / "source_version=2"
        / sample_meta["landed_file"],
        ("Cost_claims_by_type",),
    )

    ev["source"] = {
        "file": source.name,
        "sha256": ls["source_sha256"],
        "sha256_matches_manifest": sha_ok,
        "rows": src["rows"],
        "premium": _money(src["Premium"]),
        "claims_cost": _money(src["Cost_claims_year"]),
        "money_unparsed_rows": src["unparsed_rows"],
        "renewal_months": ls["batches_in_source"],
    }
    ev["landing"] = {
        "landed_rows": ls["landed_rows"],
        "quarantined_rows": ls["quarantined_rows"],
        "quarantine_reason_counts": ls["quarantine_reason_counts"],
        "rejected_rows": ls["rejected_rows"],
        "duplicate_rows": ls["duplicate_rows"],
        "duplicate_keys": ls["duplicate_keys"],
        "batches_landed": ls["batches_landed"],
        "balanced": ls["balanced"],
        "landed_premium": _money(landed["Premium"]),
        "landed_claims_cost": _money(landed["Cost_claims_year"]),
        "quarantined_premium": _money(quar["Premium"]),
        "quarantined_claims_cost": _money(quar["Cost_claims_year"]),
        "money_unparsed_rows": landed["unparsed_rows"] + quar["unparsed_rows"],
    }
    ev["bronze"] = {
        "rows": bs["bronze_rows"],
        "quarantine_rows": bs["bronze_quarantine_rows"],
        "rescued_rows": bs["bronze_rescued_rows"],
        "batches": bs["batches_in_bronze"],
        "batches_without_landing": len(bs["bronze_batches_without_landing"]),
        "balanced": bs["balanced"],
        "premium": _money(checks["bronze_premium"]),
        "claims_cost": _money(checks["bronze_claims_cost"]),
        "money_unparsed_rows": checks["bronze_money_unparsed_rows"],
        "quarantine_premium": _money(checks["bronze_quarantine_premium"]),
        "quarantine_claims_cost": _money(checks["bronze_quarantine_claims_cost"]),
    }
    ev["silver"] = {
        "rows": ss["silver_rows"],
        "bronze_rows_processed": ss["bronze_rows_processed"],
        "superseded_versions": ss["superseded_versions"],
        "parse_error_rows": ss["parse_error_rows"],
        "balanced": ss["balanced"],
        "premium": _money(ss["premium_total"]),
        "claims_cost": _money(ss["claims_cost_total"]),
        "exposure_years": round(float(ss["exposure_years_total"]), 2),
        "exposure_years_mature": round(float(ss["exposure_years_mature"]), 2),
        "mature_rows": ss["mature_rows"],
        "immature_rows": ss["immature_rows"],
        "immature_rows_not_2018": ss["immature_rows_not_2018"],
        "zero_exposure_rows": ss["zero_exposure_rows"],
        "lapsed_at_renewal_rows": ss["lapsed_at_renewal_rows"],
        "lapse_before_period_rows": ss["lapse_before_period_rows"],
        "lapse_in_period_rows": ss["lapse_in_period_rows"],
        "premium_lapse_before_period": _money(ss["premium_lapse_before_period"]),
        "contracts": ss["silver_contracts"],
    }
    ev["gold"] = {
        "fact_rows": gs["fact_rows"],
        "fact_keys": gs["fact_keys"],
        "premium": _money(gs["fact_annual_premium"]),
        "claims_cost": _money(gs["fact_claims_cost"]),
        "claims_count": gs["fact_claims_count"],
        "exposure_years": round(float(gs["fact_exposure_years"]), 2),
        "zero_exposure_rows": gs["fact_zero_exposure_rows"],
        "zero_group_with_exposure": gs["fact_zero_group_with_exposure"],
        "flag_mismatches_vs_silver": gs["fact_flag_mismatches"],
        "orphan_keys": sum(
            gs[f"fact_orphan_{k}"]
            for k in ("contract_version", "vehicle_band", "driver_band", "renewal_month")
        ),
        "table_rows": {
            k[: -len("_rows")]: gs[k]
            for k in gs
            if k.endswith("_rows")
            and (k.startswith("dim_") or k.startswith("mart_") or k.startswith("api_"))
        },
        "crossfoot_checks": gs["crossfoot_checks"],
        "crossfoot_failures": gs["crossfoot_failures"],
        "populations_cross_foot": populations_cross_foot(first["gold"], gs),
        "balanced": gs["balanced"],
    }

    # ---- populations (Gold sensitivity mart vs Silver 92)
    mart = {
        (r["period_scope"], r["population"]): r.asDict()
        for r in tables["t_mart_sensitivity"].read(spark).collect()
    }
    ties = {
        (r["scope"], r["population"]): r["ties"] for r in first["gold"]["sensitivity_vs_silver"]
    }
    ev["populations"] = [
        {
            "scope": scope,
            "population": pop,
            "suppressed": mart[(scope, pop)]["suppressed"],
            "periods": mart[(scope, pop)]["periods"],
            "premium": None
            if mart[(scope, pop)]["annual_premium"] is None
            else _money(mart[(scope, pop)]["annual_premium"]),
            "claims_cost": None
            if mart[(scope, pop)]["claims_cost"] is None
            else _money(mart[(scope, pop)]["claims_cost"]),
            "claims_count": mart[(scope, pop)]["claims_count"],
            "exposure_years": mart[(scope, pop)]["exposure_years"],
            "claims_ratio": mart[(scope, pop)]["claims_ratio"],
            "claim_frequency": mart[(scope, pop)]["claim_frequency"],
            "ties_to_silver": ties[(scope, pop)],
        }
        for scope in ("all", "mature")
        for pop in gold.POPULATIONS
        if (scope, pop) in mart
    ]
    head = next(
        p
        for p in ev["populations"]
        if (p["scope"], p["population"]) == ("all", "headline_excl_both")
    )

    # ---- stage table
    q_rows = ls["quarantined_rows"]
    reasons = ", ".join(f"{k} {v}" for k, v in ls["quarantine_reason_counts"].items()) or "none"
    ev["stages"] = [
        {
            "stage": "Source file",
            "rows": src["rows"],
            "premium": ev["source"]["premium"],
            "claims_cost": ev["source"]["claims_cost"],
            "exposure_years": None,
            "explanation": "Verified against the SHA-256 manifest. Exposure does not exist yet (derived in Silver)",
        },
        {
            "stage": "Landing: landed",
            "rows": ls["landed_rows"],
            "premium": ev["landing"]["landed_premium"],
            "claims_cost": ev["landing"]["landed_claims_cost"],
            "exposure_years": None,
            "explanation": f"−{q_rows:,} rows quarantined with reason codes, a row can carry several ({reasons}); "
            f"{ls['rejected_rows']} unreadable rows rejected. Not lost: kept in the quarantine files",
        },
        {
            "stage": "Landing: quarantined",
            "rows": q_rows,
            "premium": ev["landing"]["quarantined_premium"],
            "claims_cost": ev["landing"]["quarantined_claims_cost"],
            "exposure_years": None,
            "explanation": "Landed + quarantined = source, for rows and money",
        },
        {
            "stage": "Bronze: policy_period_raw",
            "rows": bs["bronze_rows"],
            "premium": ev["bronze"]["premium"],
            "claims_cost": ev["bronze"]["claims_cost"],
            "exposure_years": None,
            "explanation": "Equal to landed (raw strings cast for the totals)",
        },
        {
            "stage": "Bronze: policy_period_quarantine",
            "rows": bs["bronze_quarantine_rows"],
            "premium": ev["bronze"]["quarantine_premium"],
            "claims_cost": ev["bronze"]["quarantine_claims_cost"],
            "exposure_years": None,
            "explanation": "Equal to the landing quarantine; never enters Silver",
        },
        {
            "stage": "Silver: policy_period",
            "rows": ss["silver_rows"],
            "premium": ev["silver"]["premium"],
            "claims_cost": ev["silver"]["claims_cost"],
            "exposure_years": ev["silver"]["exposure_years"],
            "explanation": f"{ss['superseded_versions']} superseded CDC versions, {ss['parse_error_rows']} parse errors. "
            "Exposure derived here (DD-022: zero for lapsed-at-renewal and lapse-before-period)",
        },
        {
            "stage": "Gold: fact_policy_period",
            "rows": gs["fact_rows"],
            "premium": ev["gold"]["premium"],
            "claims_cost": ev["gold"]["claims_cost"],
            "exposure_years": ev["gold"]["exposure_years"],
            "explanation": "Equal to Silver: no row dropped or multiplied by the SCD2 join",
        },
        {
            "stage": "Gold: headline metric population",
            "rows": head["periods"],
            "premium": head["premium"],
            "claims_cost": head["claims_cost"],
            "exposure_years": head["exposure_years"],
            "explanation": f"Metric-population exclusion, not data loss: {ss['zero_exposure_rows']:,} zero-exposure periods "
            f"({ss['lapsed_at_renewal_rows']:,} lapsed at renewal + {ss['lapse_before_period_rows']:,} lapse "
            "before period) stay in the fact with their premium and cost (see populations)",
        },
    ]

    # ---- batches
    silver_by_batch = {r["batch_id"]: r for r in first["silver"]["batches"]}
    bronze_by_batch = {r["batch_id"]: r for r in first["bronze"]["batches"]}
    by_month = []
    for b in pp:
        br = bronze_by_batch.get(b["batch_id"], {})
        sr = silver_by_batch.get(b["batch_id"], {})
        row = {
            "month": f"{b['renewal_year']:04d}-{b['renewal_month']:02d}",
            "source_rows": b["source_rows"],
            "landed_rows": b["landed_rows"],
            "quarantined_rows": b["quarantined_rows"],
            "bronze_rows": br.get("bronze_rows", 0),
            "bronze_quarantine_rows": br.get("bronze_quarantine_rows", 0),
            "silver_rows": sr.get("silver_rows", 0),
            "parse_error_rows": sr.get("parse_error_rows", 0),
        }
        row["balanced"] = (
            row["source_rows"] == row["landed_rows"] + row["quarantined_rows"]
            and row["bronze_rows"] == row["landed_rows"]
            and row["bronze_quarantine_rows"] == row["quarantined_rows"]
            and row["silver_rows"] + row["parse_error_rows"] == row["bronze_rows"]
        )
        by_month.append(row)
    ev["batches"] = {
        "count": len(by_month),
        "in_source": ls["batches_in_source"],
        "balanced": sum(r["balanced"] for r in by_month),
        "by_month": by_month,
    }

    # ---- idempotency
    l2 = Counter(b["status"] for b in second["land"]["batches"])
    b2 = Counter(r["status"] for r in second["bronze"].get("runs", []))
    bronze_v2 = _versions(spark, bronze_t)
    silver_writes = {
        k: gold.writes_since(spark, t, silver_v[k]) for k, t in silver_t.items() if k in silver_v
    }
    silver_changed = sum(
        w["inserted"] + w["updated"] + w["deleted"] for w in silver_writes.values()
    )
    gold_writes = second["gold"]["writes_this_run"]
    gold_changed = sum(w["inserted"] + w["updated"] + w["deleted"] for w in gold_writes.values())
    checkpoint_entries = {
        t.name: len(Checkpoint.load(settings.checkpoint_dir, t).entries) for t in BRONZE_TABLES
    }
    stream_commits = {
        t.name: len(list((settings.checkpoint_dir / "stream" / t.name / "commits").glob("[0-9]*")))
        for t in BRONZE_TABLES
    }
    idem = {
        "landing": {
            "rerun_batch_status": dict(l2),
            "files_hashed": files_after[0],
            "files_unchanged": files_before == files_after,
            "ledger_unchanged": ledger_before == replay.load_ledger(settings.landing_dir),
            "summary_unchanged": second["land"]["summary"] == ls,
        },
        "bronze": {
            "rerun_files_processed": dict(b2),
            "delta_versions_before": bronze_v,
            "delta_versions_after": bronze_v2,
            "delta_unchanged": bronze_v == bronze_v2,
            "checkpoint_entries": checkpoint_entries,
            "stream_checkpoint_commits": stream_commits,
            "summary_unchanged": second["bronze"]["summary"] == bs,
        },
        "silver": {
            "rerun_batches_processed": len(second["silver"]["run"]["batches_processed_this_run"]),
            "rerun_rows_changed": silver_changed,
            "rerun_commits": sum(w["commits"] for w in silver_writes.values()),
            "summary_unchanged": second["silver"]["summary"] == ss,
        },
        "gold": {
            "rerun_rows_changed": gold_changed,
            "rerun_commits": sum(w["commits"] for w in gold_writes.values()),
            "tables": len(gold_writes),
            "summary_unchanged": second["gold"]["summary"] == gs,
        },
    }
    idem["layers"] = [
        {
            "layer": "Landing",
            "first_run": f"{ls['batches_landed']} batches landed",
            "rerun": f"{_statuses(l2)}; {files_after[0]:,} files byte-identical: {_yn(idem['landing']['files_unchanged'])}; "
            f"ledger unchanged: {_yn(idem['landing']['ledger_unchanged'])}",
            "evidence": "batch_id = month + source SHA-256; existing batches verified, not rewritten",
        },
        {
            "layer": "Bronze",
            "first_run": f"{sum(checkpoint_entries.values())} landing files ingested (policy-period, quarantine, sample)",
            "rerun": f"files processed: {sum(b2.values())}; Delta versions unchanged: {_yn(idem['bronze']['delta_unchanged'])}",
            "evidence": "availableNow stream checkpoint + per-file checkpoint state + Delta txnAppId",
        },
        {
            "layer": "Silver",
            "first_run": f"{ss['batches_processed']} batches merged",
            "rerun": f"batches processed: {idem['silver']['rerun_batches_processed']}; rows inserted/updated/deleted: {silver_changed}",
            "evidence": "batch_log + hash-guarded CDC MERGE; Delta history operation metrics",
        },
        {
            "layer": "Gold",
            "first_run": f"{len(gold_writes)} tables built",
            "rerun": f"rows inserted/updated/deleted: {gold_changed} across {len(gold_writes)} tables",
            "evidence": "hash-guarded MERGE; Delta history operation metrics",
        },
    ]
    ev["idempotency"] = idem

    # ---- SCD2, leakage, privacy
    ev["scd2"] = {
        "versions": checks["scd2_versions"],
        "contracts": checks["scd2_contracts"],
        "current_versions": checks["scd2_current_versions"],
        "overlapping_version_pairs": checks["scd2_overlapping_version_pairs"],
        "contracts_without_exactly_one_current": checks[
            "scd2_contracts_without_exactly_one_current"
        ],
        "empty_or_inverted_ranges": checks["scd2_empty_or_inverted_ranges"],
        "continuity_gaps": ss["dim_continuity_gaps"],
        "fact_rows_checked": checks["fact_rows_checked"],
        "fact_rows_without_exactly_one_version": checks["fact_rows_without_exactly_one_version"],
        "fact_rows_with_wrong_version": checks["fact_rows_with_wrong_version"],
    }
    silver_pp_cols = {c.lower() for c in silver_t["t_policy_period"].read(spark).columns}
    silver_all_cols = set()
    for k, t in silver_t.items():
        if k != "t_policyholder_dates" and t.exists(spark):
            silver_all_cols |= {c.lower() for c in t.read(spark).columns}
    feats, targets_, excl = (
        set(features.ML_FEATURE_COLUMNS),
        set(features.TARGET_COLUMNS),
        set(features.EXCLUDED_FROM_FEATURES),
    )
    ev["leakage"] = {
        "rows_checked": checks["leakage_rows_checked"],
        "prior_feature_mismatches": checks["leakage_prior_feature_mismatches"],
        "first_period_nonzero_prior": checks["leakage_first_period_nonzero_prior"],
        "feature_target_overlap": len(feats & targets_),
        "feature_excluded_overlap": len(feats & excl),
        "bronze_only_columns_in_silver": len(
            silver_all_cols & {c.lower() for c in features.BRONZE_ONLY_SOURCE_COLUMNS}
        ),
        "model_trained": False,
    }
    gold_cols = {k: [c.lower() for c in tables[k].read(spark).columns] for k in gold.GOLD_TABLES}
    gold_bad = sum(
        1
        for cols in gold_cols.values()
        for c in cols
        if any(b in c for b in EXACT_DATE_COLUMNS + AGE_COLUMNS)
    )
    ev["privacy"] = {
        "silver_exact_date_columns": sum(
            1 for c in silver_pp_cols if any(b in c for b in EXACT_DATE_COLUMNS)
        ),
        "restricted_date_rows": ss["restricted_date_rows"],
        "silver_contracts": ss["silver_contracts"],
        "gold_tables_checked": len(gold_cols),
        "gold_exact_date_or_age_columns": gold_bad,
    }

    # ---- suppression (cells of the last Gold run, still in this Spark session)
    min_pub = spark.sql(
        "SELECT min(contracts) AS m FROM gold_cells WHERE NOT suppressed"
    ).collect()[0]["m"]
    audit = first["gold"]["disclosure_audit"]
    ev["suppression"] = {
        "min_contracts": gold.MIN_CONTRACTS,
        "cells": gs["cells"],
        "suppressed_below_min": gs["cells_suppressed_below_min"],
        "suppressed_complementary": gs["cells_suppressed_complementary"],
        "min_published_contracts": min_pub,
        "audit_ok": audit["ok"],
        "recoverable_cells": len(audit["recoverable_suppressed_cells"]),
        "recoverable_small_unions": len(audit["recoverable_small_suppressed_unions"]),
        "suppressed_by_mart": [
            {
                "mart": r["mart_table"],
                "population": r["population"],
                "suppressed_periods": r["suppressed_periods"],
                "published_periods": r["published_periods"],
                "totals_tie": r["totals_tie"],
            }
            for r in first["gold"]["crossfoot"]
            if r["mart_table"] != "api_segment_metrics"
        ],
    }

    # ---- claim-type sample
    sample_x = next(
        r for r in first["gold"]["crossfoot"] if r["mart_table"] == "mart_claim_type_sample"
    )
    sample_cost = _dec(gs["silver_sample_claims_cost"])
    fact_cols = set(gold_cols["t_fact_policy_period"])
    ev["claim_type_sample"] = {
        "source_rows": src_sample["rows"],
        "landing_rows": land_sample["rows"],
        "landing_duplicate_rows": sample_meta["duplicate_rows"],
        "bronze_rows": checks["bronze_sample_rows"],
        "silver_rows": ss["sample_silver_rows"],
        "silver_duplicates_removed": ss["sample_duplicates_removed"],
        "gold_published_rows": sample_x["published_periods"],
        "gold_suppressed_rows": sample_x["suppressed_periods"],
        "fact_columns_from_sample": len(
            fact_cols & {"claim_type", "claims_cost_by_type", "cost_claims_by_type"}
        ),
        "fact_claims_cost_equals_silver_policy_cost": ev["gold"]["claims_cost"]
        == ev["silver"]["claims_cost"],
        "stages": [
            {
                "stage": "Source file",
                "rows": src_sample["rows"],
                "cost_by_type": _money(src_sample["Cost_claims_by_type"]),
                "explanation": "Separate partial extract published with the dataset",
            },
            {
                "stage": "Landing",
                "rows": land_sample["rows"],
                "cost_by_type": _money(land_sample["Cost_claims_by_type"]),
                "explanation": f"Byte-identical; {sample_meta['duplicate_rows']} exact duplicate rows kept and counted",
            },
            {
                "stage": "Bronze: claim_type_sample_raw",
                "rows": checks["bronze_sample_rows"],
                "cost_by_type": _money(checks["bronze_sample_cost_by_type"]),
                "explanation": "Equal to landing",
            },
            {
                "stage": "Silver: claim_type_sample",
                "rows": ss["sample_silver_rows"],
                "cost_by_type": _money(sample_cost),
                "explanation": f"−{ss['sample_duplicates_removed']:,} exact duplicates removed (DD-013); source_row_count keeps the multiplicity",
            },
            {
                "stage": "Gold: mart_claim_type_sample",
                "rows": sample_x["published_periods"] + sample_x["suppressed_periods"],
                "cost_by_type": _money(
                    _dec(sample_x["published_claims_cost"])
                    + _dec(sample_x["suppressed_claims_cost"])
                ),
                "explanation": f"{sample_x['published_periods']:,} rows published + {sample_x['suppressed_periods']:,} in suppressed "
                "claim types; labelled SAMPLE ONLY, no key to the fact",
            },
        ],
    }

    ev["gates"] = pipeline_gates(ev)
    ev["test_runs"] = None
    return ev


def populations_cross_foot(gold_report: dict, gs: dict) -> bool:
    """Headline + lapsed at renewal + lapse before period = all periods (rows, EUR,
    exposure) in every scope, and all periods = the fact. Uses the unpublished
    component totals; returns only the verdict."""
    tot = {(r["scope"], r["population"]): r["gold"] for r in gold_report["sensitivity_vs_silver"]}
    parts = ("headline_excl_both", "only_lapsed_at_renewal", "only_lapse_before_period")
    ok = True
    for scope in ("all", "mature"):
        allp = tot[(scope, "all_periods")]
        for k in ("periods", "annual_premium", "claims_cost"):
            ok &= sum(tot[(scope, p)][k] for p in parts) == allp[k]
        # each population total is rounded to 2 dp, so the parts may differ by a cent
        exposure = sum(tot[(scope, p)]["exposure_years"] for p in parts)
        ok &= abs(exposure - allp["exposure_years"]) < 0.015
    a = tot[("all", "all_periods")]
    ok &= a["periods"] == gs["fact_rows"]
    ok &= (
        a["annual_premium"] == gs["fact_annual_premium"]
        and a["claims_cost"] == gs["fact_claims_cost"]
    )
    return bool(ok)


def _statuses(counts: dict) -> str:
    return ", ".join(f"{k.replace('_', ' ')}: {v}" for k, v in sorted(counts.items())) or "none"


def _yn(v: bool) -> str:
    return "yes" if v else "no"


# ------------------------------------------------------------------ gates


def pipeline_gates(ev: dict) -> list[dict]:
    s, la, br, sv, gd = ev["source"], ev["landing"], ev["bronze"], ev["silver"], ev["gold"]
    d = _dec
    g = []
    src_eq = s["rows"] == la["landed_rows"] + la["quarantined_rows"] + la["rejected_rows"]
    src_money = d(s["premium"]) == d(la["landed_premium"]) + d(la["quarantined_premium"]) and d(
        s["claims_cost"]
    ) == d(la["landed_claims_cost"]) + d(la["quarantined_claims_cost"])
    g.append(
        _gate(
            "G01",
            "Source → landing",
            "source = landed + quarantined + rejected (rows and €)",
            f"{s['rows']:,} = {la['landed_rows']:,} + {la['quarantined_rows']:,} + {la['rejected_rows']:,}; "
            f"€ ties: {_yn(src_money)}; SHA-256 = manifest: {_yn(bool(s['sha256_matches_manifest']))}",
            src_eq and src_money and la["balanced"] and s["sha256_matches_manifest"] is not False,
            "landing/_control/reconciliation_summary.json",
        )
    )
    lb_money = d(br["premium"]) == d(la["landed_premium"]) and d(br["claims_cost"]) == d(
        la["landed_claims_cost"]
    )
    lb_q = br["quarantine_rows"] == la["quarantined_rows"]
    g.append(
        _gate(
            "G02",
            "Landing → Bronze",
            "Bronze = landed; Bronze quarantine = landing quarantine; € equal",
            f"{br['rows']:,} = {la['landed_rows']:,}; {br['quarantine_rows']} = {la['quarantined_rows']}; € ties: {_yn(lb_money)}",
            br["balanced"] and br["rows"] == la["landed_rows"] and lb_q and lb_money,
            "lakehouse/_control/bronze_reconciliation.json",
        )
    )
    clean = sv["superseded_versions"] == 0 and sv["parse_error_rows"] == 0
    bs_money = d(sv["premium"]) == d(br["premium"]) and d(sv["claims_cost"]) == d(br["claims_cost"])
    g.append(
        _gate(
            "G03",
            "Bronze → Silver",
            "Silver = Bronze − superseded − parse errors; € equal when both are 0",
            f"{sv['rows']:,} = {sv['bronze_rows_processed']:,} − {sv['superseded_versions']} − {sv['parse_error_rows']}; € ties: {_yn(bs_money)}",
            sv["balanced"] and (bs_money or not clean),
            "lakehouse/_control/silver_reconciliation.json",
        )
    )
    sg = (
        gd["fact_rows"] == sv["rows"] == gd["fact_keys"]
        and gd["premium"] == sv["premium"]
        and gd["claims_cost"] == sv["claims_cost"]
        and gd["exposure_years"] == sv["exposure_years"]
    )
    g.append(
        _gate(
            "G04",
            "Silver → Gold fact",
            "rows, keys, premium, claim cost, exposure equal; no orphan keys",
            f"{gd['fact_rows']:,} rows; € and exposure equal: {_yn(sg)}; orphan keys {gd['orphan_keys']}",
            sg and gd["orphan_keys"] == 0 and gd["balanced"],
            "lakehouse/_control/gold_reconciliation.json",
        )
    )
    pops = {(p["scope"], p["population"]): p for p in ev["populations"]}
    # Computed in build() from the unpublished component totals; only the result is kept,
    # so suppressed populations are checked without their values entering the evidence.
    pop_money = gd["populations_cross_foot"] and all(p["ties_to_silver"] for p in ev["populations"])
    chain = d(s["premium"]) == d(gd["premium"]) + d(la["quarantined_premium"]) and d(
        s["claims_cost"]
    ) == d(gd["claims_cost"]) + d(la["quarantined_claims_cost"])
    g.append(
        _gate(
            "G05",
            "Premium and claim-cost cross-foot",
            "source € = Gold fact € + quarantined €; headline + zero-exposure groups = all periods; every mart ties",
            f"chain ties: {_yn(chain)}; populations tie: {_yn(bool(pop_money))}; "
            f"mart cross-foot {gd['crossfoot_checks'] - gd['crossfoot_failures']}/{gd['crossfoot_checks']}",
            chain and bool(pop_money) and gd["crossfoot_failures"] == 0,
            "docs/evidence/reconciliation_summary.json (stages, populations)",
        )
    )
    head = pops.get(("all", "headline_excl_both"))
    exp_ok = (
        sv["exposure_years"] == gd["exposure_years"]
        and head is not None
        and head["exposure_years"] == gd["exposure_years"]
        and gd["zero_group_with_exposure"] == 0
    )
    g.append(
        _gate(
            "G06",
            "Exposure cross-foot",
            "Silver = Gold fact = headline population; zero-exposure groups carry 0",
            f"{sv['exposure_years']:,.2f} = {gd['exposure_years']:,.2f} = "
            f"{(head or {}).get('exposure_years') or 0:,.2f}; zero-exposure rows with exposure: {gd['zero_group_with_exposure']}",
            exp_ok,
            "lakehouse/_control/silver_reconciliation.json, gold_reconciliation.json",
        )
    )
    b = ev["batches"]
    g.append(
        _gate(
            "G07",
            "Batch balance (every renewal month)",
            f"{b['in_source']}/{b['in_source']} balanced at every layer",
            f"{b['balanced']}/{b['count']}",
            b["balanced"] == b["count"] == b["in_source"],
            "landing reconciliation.csv, bronze/silver by-batch CSVs",
        )
    )
    i = ev["idempotency"]
    g.append(
        _gate(
            "G08",
            "Idempotency: landing",
            "rerun lands nothing; files and ledger unchanged",
            f"{_statuses(i['landing']['rerun_batch_status'])}; files unchanged: {_yn(i['landing']['files_unchanged'])}",
            set(i["landing"]["rerun_batch_status"]) == {"already_landed"}
            and i["landing"]["files_unchanged"]
            and i["landing"]["ledger_unchanged"],
            "rerun in the evidence build",
        )
    )
    g.append(
        _gate(
            "G09",
            "Idempotency: Bronze",
            "rerun ingests nothing; Delta versions unchanged",
            f"files ingested: {i['bronze']['rerun_files_processed'].get('ingested', 0)}; versions unchanged: {_yn(i['bronze']['delta_unchanged'])}",
            i["bronze"]["rerun_files_processed"].get("ingested", 0) == 0
            and i["bronze"]["delta_unchanged"]
            and i["bronze"]["summary_unchanged"],
            "rerun in the evidence build",
        )
    )
    g.append(
        _gate(
            "G10",
            "Idempotency: Silver",
            "rerun merges no batch; 0 rows inserted/updated/deleted",
            f"batches {i['silver']['rerun_batches_processed']}; rows changed {i['silver']['rerun_rows_changed']}",
            i["silver"]["rerun_batches_processed"] == 0
            and i["silver"]["rerun_rows_changed"] == 0
            and i["silver"]["summary_unchanged"],
            "Delta history operation metrics",
        )
    )
    g.append(
        _gate(
            "G11",
            "Idempotency: Gold",
            "0 rows inserted/updated/deleted in every table",
            f"rows changed {i['gold']['rerun_rows_changed']} across {i['gold']['tables']} tables",
            i["gold"]["rerun_rows_changed"] == 0 and i["gold"]["summary_unchanged"],
            "Delta history operation metrics",
        )
    )
    sc = ev["scd2"]
    scd_ok = (
        sc["overlapping_version_pairs"] == 0
        and sc["contracts_without_exactly_one_current"] == 0
        and sc["current_versions"] == sc["contracts"] == sv["contracts"]
        and sc["empty_or_inverted_ranges"] == 0
        and sc["fact_rows_without_exactly_one_version"] == 0
        and sc["fact_rows_with_wrong_version"] == 0
        and sc["fact_rows_checked"] == gd["fact_rows"]
    )
    g.append(
        _gate(
            "G12",
            "SCD2 integrity",
            "no overlaps; one current version per contract; one version per fact row",
            f"overlaps {sc['overlapping_version_pairs']}; current {sc['current_versions']:,} = contracts {sc['contracts']:,}; "
            f"fact rows without exactly one version {sc['fact_rows_without_exactly_one_version']}",
            scd_ok,
            "sql/reconcile/90_e2e_checks.sql",
        )
    )
    lk = ev["leakage"]
    lk_ok = (
        lk["prior_feature_mismatches"] == 0
        and lk["first_period_nonzero_prior"] == 0
        and lk["feature_target_overlap"] == 0
        and lk["feature_excluded_overlap"] == 0
        and lk["bronze_only_columns_in_silver"] == 0
        and lk["rows_checked"] == sv["rows"]
    )
    g.append(
        _gate(
            "G13",
            "Future-claim leakage controls",
            "prior_* use only earlier periods; allow-list excludes targets and snapshots",
            f"mismatches {lk['prior_feature_mismatches']} of {lk['rows_checked']:,}; overlaps 0: {_yn(lk['feature_target_overlap'] + lk['feature_excluded_overlap'] == 0)}",
            lk_ok,
            "sql/reconcile/90_e2e_checks.sql; silver/features.py",
        )
    )
    pv = ev["privacy"]
    pv_ok = (
        pv["silver_exact_date_columns"] == 0
        and pv["gold_exact_date_or_age_columns"] == 0
        and pv["restricted_date_rows"] == pv["silver_contracts"]
    )
    g.append(
        _gate(
            "G14",
            "Privacy: restricted dates, bands downstream",
            "exact dates only in restricted; no dates or ages in Gold",
            f"Silver date columns {pv['silver_exact_date_columns']}; Gold date/age columns {pv['gold_exact_date_or_age_columns']} "
            f"in {pv['gold_tables_checked']} tables",
            pv_ok,
            "Delta table schemas",
        )
    )
    su = ev["suppression"]
    su_ok = (
        su["audit_ok"]
        and su["recoverable_cells"] == 0
        and su["recoverable_small_unions"] == 0
        and (su["min_published_contracts"] or 0) >= su["min_contracts"]
        and all(r["totals_tie"] for r in su["suppressed_by_mart"])
    )
    g.append(
        _gate(
            "G15",
            "Small-group suppression",
            f"no published cell under {su['min_contracts']} contracts; none recoverable",
            f"smallest published {su['min_published_contracts']}; suppressed {su['suppressed_below_min']} + "
            f"{su['suppressed_complementary']} complementary; recoverable 0: {_yn(su['recoverable_cells'] == 0)}",
            su_ok,
            "gold/disclosure.py audit; gold_reconciliation.json",
        )
    )
    ct = ev["claim_type_sample"]
    ct_ok = (
        ct["source_rows"] == ct["landing_rows"] == ct["bronze_rows"]
        and ct["silver_rows"] == ct["bronze_rows"] - ct["silver_duplicates_removed"]
        and ct["gold_published_rows"] + ct["gold_suppressed_rows"] == ct["silver_rows"]
        and ct["fact_columns_from_sample"] == 0
        and ct["fact_claims_cost_equals_silver_policy_cost"]
    )
    g.append(
        _gate(
            "G16",
            "Claim-type sample separation",
            "own lineage; duplicates removed only in Silver; never in the fact",
            f"{ct['source_rows']:,} → {ct['silver_rows']:,} (−{ct['silver_duplicates_removed']}); "
            f"fact columns from sample {ct['fact_columns_from_sample']}",
            ct_ok,
            "claim_type_sample stages",
        )
    )
    zr = (
        sv["immature_rows_not_2018"] == 0
        and gd["zero_group_with_exposure"] == 0
        and sv["zero_exposure_rows"]
        == sv["lapsed_at_renewal_rows"] + sv["lapse_before_period_rows"]
        and gd["zero_exposure_rows"] == sv["zero_exposure_rows"]
    )
    g.append(
        _gate(
            "G17",
            "Zero-exposure and immature treatment (DD-022)",
            "zero exposure = lapsed at renewal + lapse before period; immature = 2018 only",
            f"{sv['zero_exposure_rows']:,} = {sv['lapsed_at_renewal_rows']:,} + {sv['lapse_before_period_rows']}; "
            f"immature outside 2018: {sv['immature_rows_not_2018']}",
            zr,
            "silver/gold reconciliation",
        )
    )
    for n, (check, expected, actual, evidence) in enumerate(NOT_IMPLEMENTED, start=18):
        g.append(
            {
                "gate": f"G{n:02d}",
                "check": check,
                "expected": expected,
                "actual": actual,
                "status": "NOT IMPLEMENTED",
                "evidence": evidence,
            }
        )
    return g


def pipeline_view(ev: dict) -> dict:
    """The part of the evidence that a pipeline rebuild must reproduce exactly."""
    return {k: v for k, v in ev.items() if k != "test_runs"}
