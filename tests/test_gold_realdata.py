"""Gold on the REAL data (Docker: data/ mounted). Lands, ingests Bronze, builds Silver,
builds Gold, then reruns Gold. Pins the reconciliation the step must explain."""

import json
from decimal import Decimal
from pathlib import Path

import pytest

from claims_lakehouse.bronze import ingest
from claims_lakehouse.config import Settings
from claims_lakehouse.gold import run as gold
from claims_lakehouse.land import replay
from claims_lakehouse.silver import run as silver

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
    tmp = tmp_path_factory.mktemp("real_gold")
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
    ingest.run(settings, spark=spark)
    silver.run(settings, spark=spark)
    first = gold.run(settings, spark=spark)
    second = gold.run(settings, spark=spark)
    tables = gold.targets(settings)
    marts = {
        key: [r.asDict() for r in tables[key].read(spark).collect()]
        for key in (
            "t_mart_sensitivity",
            "t_mart_portfolio_monthly",
            "t_mart_segment",
            "t_mart_claim_type_sample",
        )
    }
    evidence = ROOT / "data" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "gold_reconciliation_realdata.json").write_text(
        json.dumps({"first": first, "second": second, "marts": marts}, indent=2, default=str),
        encoding="utf-8",
    )
    return first, second, marts


def test_real_fact_reconciles_to_silver(runs):
    s = runs[0]["summary"]
    assert s["fact_rows"] == s["silver_rows"] == s["fact_keys"] == 105_457
    assert s["fact_missing_contract_version"] == 0 and s["fact_orphan_contract_version"] == 0
    assert s["fact_annual_premium"] == s["silver_annual_premium"] == Decimal("33318874.23")
    assert s["fact_claims_cost"] == s["silver_claims_cost"] == Decimal("16186963.79")
    assert s["fact_exposure_years"] == s["silver_exposure_years"]
    assert s["fact_zero_exposure_rows"] == 14_431 + 404
    assert s["fact_zero_group_with_exposure"] == 0 and s["immature_rows_before_2018"] == 0
    assert s["dim_contract_rows"] == s["silver_dim_contract_rows"] == 102_439
    assert s["dim_contract_current_rows"] == 53_450
    assert s["balanced"]


def test_real_sensitivity_ties_to_silver(runs):
    first, _, marts = runs
    assert all(r["ties"] for r in first["sensitivity_vs_silver"])
    sens = {(r["period_scope"], r["population"]): r for r in marts["t_mart_sensitivity"]}
    head = sens[("all", "headline_excl_both")]
    assert not head["suppressed"] and head["periods"] == 90_622
    assert head["annual_premium"] == Decimal("28315897.24") and head["claims_cost"] == Decimal(
        "16166282.56"
    )
    assert sens[("all", "only_lapse_before_period")]["annual_premium"] == Decimal("130032.57")


def test_real_marts_crossfoot_and_suppression_is_safe(runs):
    first = runs[0]
    assert first["crossfoot"] and all(r["totals_tie"] for r in first["crossfoot"])
    assert first["disclosure_audit"]["ok"]
    assert first["disclosure_audit"]["recoverable_suppressed_cells"] == []


def test_real_claim_type_sample_mart_is_separate(runs):
    first, _, marts = runs
    sample = marts["t_mart_claim_type_sample"]
    assert sample and all(r["is_sample"] for r in sample)
    published_rows = sum(r["sample_rows"] or 0 for r in sample)
    assert published_rows <= 7_234
    assert first["summary"]["silver_sample_source_rows"] == 7_366


def test_real_gold_rerun_rewrites_nothing(runs):
    first, second, _ = runs
    for name, writes in second["writes_this_run"].items():
        assert (writes["inserted"], writes["updated"], writes["deleted"]) == (0, 0, 0), name
    assert second["summary"] == first["summary"]
