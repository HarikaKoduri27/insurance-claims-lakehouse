"""Helpers for Gold tests (SYNTHETIC data only)."""

from __future__ import annotations

from pathlib import Path

from bronze_helpers import FIXTURES, settings_for
from claims_lakehouse.bronze import ingest
from claims_lakehouse.gold import run as gold
from claims_lakehouse.land import replay
from claims_lakehouse.silver import run as silver

GOLD_FIXTURE = FIXTURES / "policy_periods_gold_synthetic.csv"
GOLD_SAMPLE = FIXTURES / "claim_type_sample_gold_synthetic.csv"


def build_silver(spark, tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    replay.run(
        settings,
        record_origin="synthetic_fixture",
        source_path=GOLD_FIXTURE,
        sample_path=GOLD_SAMPLE,
    )
    ingest.run(settings, spark=spark)
    silver.run(settings, spark=spark)


def run_gold(spark, tmp_path: Path, **kw) -> dict:
    return gold.run(settings_for(tmp_path), spark=spark, **kw)


def table(spark, tmp_path: Path, key: str):
    return gold.targets(settings_for(tmp_path))[key].read(spark)


def rows(spark, tmp_path: Path, key: str) -> list[dict]:
    return [r.asDict() for r in table(spark, tmp_path, key).collect()]
