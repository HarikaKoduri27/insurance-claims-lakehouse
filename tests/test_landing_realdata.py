"""Landing on the REAL downloaded data. Skipped when data/raw is absent (e.g. in CI).

These assertions pin the counts approved after profiling. A change here means the
source or the rules changed and must be reported, not silently accepted.
"""

import json
from pathlib import Path

import pytest

from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"

pytestmark = [
    pytest.mark.realdata,
    pytest.mark.skipif(
        not (RAW / replay.MAIN_FILE).is_file() or not (ROOT / "data" / "manifest.json").is_file(),
        reason="real data not downloaded (run scripts/download_data.py)",
    ),
]


@pytest.fixture(scope="module")
def landed(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("real")
    settings = Settings.from_env(
        env={"DATA_DIR": str(ROOT / "data"), "LANDING_DIR": str(tmp / "landing")}, dotenv_path=None
    )
    first = replay.run(settings)
    second = replay.run(settings)
    return tmp / "landing", first, second


def test_real_counts_match_approved_profile(landed):
    _, first, _ = landed
    s = first["summary"]
    assert s["source_rows"] == 105_555
    assert s["rejected_rows"] == 0
    assert s["quarantined_rows"] == 98
    assert s["quarantine_reason_counts"] == {"LICENCE_AFTER_RENEWAL": 31, "START_AFTER_RENEWAL": 68}
    assert s["landed_rows"] == 105_555 - 98
    assert s["duplicate_rows"] == 0 and s["duplicate_keys"] == 0
    assert s["complete"] and s["balanced"]
    assert s["claim_type_sample"]["duplicate_rows"] == 132
    assert s["claim_type_sample"]["landed_rows"] == 7_366


def test_real_batches_are_monthly_and_chronological(landed):
    _, first, _ = landed
    labels = [(b["renewal_year"], b["renewal_month"]) for b in first["batches"]]
    assert labels == sorted(labels)
    assert labels[0] == (2015, 11) and labels[-1] == (2018, 11)
    assert len(labels) == len(set(labels)) == first["summary"]["batches_in_source"]


def test_real_rerun_is_idempotent(landed):
    landing, first, second = landed
    assert {b["status"] for b in second["batches"]} == {"already_landed"}
    assert second["summary"] == first["summary"]
    ledger = json.loads((landing / "_control" / "batch_ledger.json").read_text(encoding="utf-8"))
    assert len(ledger["batches"]) == first["summary"]["batches_in_source"] + 1  # + sample


def test_real_records_are_marked_source(landed):
    landing, _, _ = landed
    for meta in (landing / "policy_period").rglob("_batch.json"):
        assert json.loads(meta.read_text(encoding="utf-8"))["record_origin"] == "source"
