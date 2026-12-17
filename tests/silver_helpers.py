"""Helpers for Silver tests (SYNTHETIC data only)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

from bronze_helpers import FIXTURES, SAMPLE, settings_for
from claims_lakehouse.bronze import ingest
from claims_lakehouse.bronze.plan import POLICY_PERIOD_RAW
from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.land import replay
from claims_lakehouse.silver import run as silver

SILVER_FIXTURE = FIXTURES / "policy_periods_silver_synthetic.csv"


def land(tmp_path: Path, **kw) -> dict:
    kw.setdefault("sample_path", SAMPLE)
    return replay.run(
        settings_for(tmp_path), record_origin="synthetic_fixture", source_path=SILVER_FIXTURE, **kw
    )


def bronze(spark, tmp_path: Path) -> dict:
    return ingest.run(settings_for(tmp_path), spark=spark)


def run_silver(spark, tmp_path: Path) -> dict:
    return silver.run(settings_for(tmp_path), spark=spark)


def pipeline(spark, tmp_path: Path, **land_kw) -> dict:
    land(tmp_path, **land_kw)
    bronze(spark, tmp_path)
    return run_silver(spark, tmp_path)


def table(spark, tmp_path: Path, key: str):
    return silver.targets(settings_for(tmp_path))[key].read(spark)


def rows_by_key(spark, tmp_path: Path) -> dict:
    df = table(spark, tmp_path, "t_policy_period")
    return {(r["contract_id"], r["period_start_date"]): r.asDict() for r in df.collect()}


def append_bronze_version(
    spark,
    tmp_path: Path,
    contract_id: str,
    period_start: str,
    changes: dict[str, str],
    batch_id: str,
    landed_at: datetime,
) -> None:
    """Append another version of an existing Bronze row under a new batch_id.

    Simulates a corrected record delivered later (or an old one replayed): something
    the real source never does, so it exists only in tests, with synthetic origin.
    """
    from pyspark.sql import functions as F

    target = Target.for_table(settings_for(tmp_path), POLICY_PERIOD_RAW)
    df = (
        target.read(spark)
        .where((F.col("ID") == contract_id) & (F.col("Date_last_renewal") == period_start))
        .limit(1)
    )
    for column, value in changes.items():
        df = df.withColumn(column, F.lit(value))
    df = (
        df.withColumn("batch_id", F.lit(batch_id))
        .withColumn("landed_at", F.lit(landed_at))
        .withColumn("ingested_at", F.lit(datetime.now(UTC)))
        .withColumn("landing_file", F.lit(f"synthetic-correction/{batch_id}.csv"))
        .withColumn("landing_line_number", F.lit(2))
    )
    assert df.count() == 1
    df.write.format("delta").mode("append").save(target.location)


def exposure(start: date, end: date) -> float:
    return round(max((end - start).days, 0) / 365.25, 6)
