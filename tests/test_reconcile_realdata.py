"""End-to-end reconciliation on the REAL data (Docker, data/ mounted).

Rebuilds the evidence from the verified raw files in a fresh directory and checks
that it reproduces the committed aggregate-only summary exactly.
"""

from pathlib import Path

import pytest

from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay
from claims_lakehouse.reconcile import evidence as E
from claims_lakehouse.reconcile.run import build, pipeline_view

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
def ev(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("real_e2e")
    settings = Settings.from_env(
        env={
            "DATA_DIR": str(ROOT / "data"),
            "LANDING_DIR": str(tmp / "landing"),
            "LAKEHOUSE_DIR": str(tmp / "lakehouse"),
            "CHECKPOINT_DIR": str(tmp / "lakehouse" / "_checkpoints"),
        },
        dotenv_path=None,
    )
    return build(settings, spark=spark)


def test_real_pipeline_gates_pass(ev):
    E.assert_aggregate_only(ev)
    assert [g["gate"] for g in ev["gates"] if g["status"] == "FAIL"] == []


def test_real_known_differences_are_explained(ev):
    assert ev["source"]["rows"] == 105_555 and ev["source"]["sha256_matches_manifest"]
    assert ev["landing"]["quarantined_rows"] == 98 and ev["landing"]["rejected_rows"] == 0
    assert ev["gold"]["fact_rows"] == 105_457
    assert ev["claim_type_sample"]["silver_duplicates_removed"] == 132
    assert ev["silver"]["lapse_before_period_rows"] == 404
    assert ev["batches"]["balanced"] == ev["batches"]["count"] == 37


@pytest.mark.skipif(not E.EVIDENCE_FILE.is_file(), reason="evidence not generated yet")
def test_real_rebuild_reproduces_committed_evidence(ev):
    assert pipeline_view(ev) == pipeline_view(E.load_evidence())
