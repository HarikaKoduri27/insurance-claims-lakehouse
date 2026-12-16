"""Bronze on the REAL data. Needs the downloaded dataset and a working Spark/Delta.

Pins the approved landing counts: 105,457 landed rows go to Bronze, the 98 quarantined
rows go to the separate quarantine table, 0 rejected, 37 monthly batches, and the
claim-type sample (7,366 rows, duplicates kept). A rerun ingests nothing.
"""

import json
from pathlib import Path

import pytest

from claims_lakehouse.bronze import ingest
from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"

pytestmark = [
    pytest.mark.realdata,
    pytest.mark.spark,
    pytest.mark.skipif(
        not (RAW / replay.MAIN_FILE).is_file() or not (ROOT / "data" / "manifest.json").is_file(),
        reason="real data not downloaded (run scripts/download_data.py)",
    ),
]


@pytest.fixture(scope="module")
def runs(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("real_bronze")
    settings = Settings.from_env(
        env={
            "DATA_DIR": str(ROOT / "data"),
            "LANDING_DIR": str(tmp / "landing"),
            "LAKEHOUSE_DIR": str(tmp / "lakehouse"),
            "CHECKPOINT_DIR": str(tmp / "lakehouse" / "_checkpoints"),
        },
        dotenv_path=None,
    )
    replay.run(settings)
    first = ingest.run(settings, spark=spark)
    second = ingest.run(settings, spark=spark)
    evidence = ROOT / "data" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "bronze_reconciliation_realdata.json").write_text(
        json.dumps({"first": first, "second_run": second["runs"]}, indent=2, default=str),
        encoding="utf-8",
    )
    return first, second


def test_real_bronze_counts(runs):
    s = runs[0]["summary"]
    assert s["source_rows"] == 105_555
    assert s["landed_rows"] == s["bronze_rows"] == 105_457
    assert s["landing_quarantined_rows"] == s["bronze_quarantine_rows"] == 98
    assert s["landing_rejected_rows"] == 0
    assert s["bronze_rescued_rows"] == 0
    assert s["batches_landed"] == s["batches_in_bronze"] == 37
    assert s["balanced"]
    assert s["claim_type_sample"] == {"landed_rows": 7_366, "bronze_rows": 7_366,
                                      "duplicate_rows_kept": 132}  # fmt: skip


def test_real_bronze_every_batch_balanced(runs):
    assert all(b["balanced"] for b in runs[0]["batches"])
    jan18 = next(
        b for b in runs[0]["batches"] if (b["renewal_year"], b["renewal_month"]) == (2018, 1)
    )
    assert jan18["bronze_quarantine_rows"] == 24


def test_real_bronze_rerun_ingests_nothing(runs):
    first, second = runs
    assert {r["status"] for r in second["runs"]} <= {"skipped_already_in_bronze"}
    assert second["summary"] == first["summary"]
